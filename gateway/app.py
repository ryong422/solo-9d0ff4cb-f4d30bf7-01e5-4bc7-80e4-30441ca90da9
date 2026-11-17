"""HTTP 入口网关（FastAPI + httpx）。

职责：
  * 仅转发 GET 请求到上游，按轮询（round-robin）选择「健康且未排空」的节点；
  * 周期性主动探测上游，探测结论只影响健康标志，绝不改动人工排空标志；
  * 提供排空 / 恢复 / 状态管理 API；所有节点都不可接流时返回 503；
  * 排空期间新请求不再进入该节点，已在途的请求继续等待原响应返回；
  * 排空 API 阻塞到在途请求全部结束后才报告 drained=true；
  * 超时 / 连接错误 / 5xx 不虚报成功，并同步刷新健康状态，在途计数靠 try/finally 保证准确。

下载/断点续传相关：
  * 请求侧透传 Range / If-Range / Accept-Encoding 等端到端头；
  * 响应正文使用上游原始字节（aiter_raw）边收边发，不在这里解压/重压，
    因此正文与 Content-Encoding、Content-Range、Content-Length、强 ETag 始终一致；
  * 支持 identity 与 gzip 两种表示的 200/206 原样透传；
  * 若客户端用强 ETag 做 If-Range，而上游仍返回了 ETag 不匹配的 206 片段，
    网关丢弃该片段并改取整包，绝不把不同版本/编码的片段拼给客户端；
  * 在途计数覆盖整条下载流：只有完整发完才算成功；客户端取消记 aborted，
    上游流中断记 error 并降级节点，两条路径都不会误报成功或遗留计数。
"""
from __future__ import annotations

import asyncio
import os
import time
from contextlib import asynccontextmanager
from dataclasses import dataclass, field
from typing import AsyncIterator, Optional

import httpx
from anyio import CancelScope
from fastapi import FastAPI, Header, Request
from fastapi.responses import JSONResponse, StreamingResponse

# ----------------------------- 配置 -----------------------------

UPSTREAMS_RAW = os.environ.get(
    "UPSTREAMS",
    "node1=http://upstream1:8000,node2=http://upstream2:8000",
)
PROBE_INTERVAL = float(os.environ.get("PROBE_INTERVAL", "2.0"))
PROBE_TIMEOUT = float(os.environ.get("PROBE_TIMEOUT", "1.5"))
REQUEST_TIMEOUT = float(os.environ.get("REQUEST_TIMEOUT", "15.0"))
DRAIN_DEFAULT_TIMEOUT = float(os.environ.get("DRAIN_DEFAULT_TIMEOUT", "30.0"))

# 逐跳（hop-by-hop）头：只在单条连接内有意义，不能透传。
_HOP_BY_HOP = {
    "connection",
    "keep-alive",
    "proxy-authenticate",
    "proxy-authorization",
    "te",
    "trailer",
    "trailers",
    "transfer-encoding",
    "upgrade",
}

# 请求侧额外丢弃：Host 由 httpx 依目标 URL 重写；GET 无正文，长度不转发。
_REQUEST_DROP = _HOP_BY_HOP | {"host", "content-length"}


def _parse_upstreams(raw: str) -> list[tuple[str, str]]:
    out: list[tuple[str, str]] = []
    for item in raw.split(","):
        item = item.strip()
        if not item:
            continue
        name, _, url = item.partition("=")
        if not _:
            raise ValueError(f"非法 UPSTREAMS 条目: {item!r}，应为 name=url")
        out.append((name.strip(), url.strip().rstrip("/")))
    if not out:
        raise ValueError("至少需要配置一个上游节点")
    return out


# ----------------------------- 头处理 -----------------------------

def _connection_tokens(values: list[str]) -> set[str]:
    """Connection 头里点名的头同样是逐跳头，必须一并剥离。"""
    tokens: set[str] = set()
    for value in values:
        for token in value.split(","):
            token = token.strip().lower()
            if token:
                tokens.add(token)
    return tokens


def _forward_request_headers(request: Request) -> list[tuple[bytes, bytes]]:
    """构造转发给上游的请求头。

    透传所有端到端头（含 Range / If-Range / Accept-Encoding / If-None-Match 等），
    去掉逐跳头与 Host。客户端未声明 Accept-Encoding 时显式用 identity，
    避免 httpx 默认加上的 gzip,deflate 让上游返回客户端没要求的压缩表示。
    """
    raw_headers = list(getattr(request.headers, "raw", []))
    drop = set(_REQUEST_DROP)
    drop |= _connection_tokens(
        value.decode("latin-1")
        for key, value in raw_headers
        if key.lower() == b"connection"
    )

    forwarded: list[tuple[bytes, bytes]] = []
    has_accept_encoding = False
    for key, value in raw_headers:
        name = key.decode("latin-1").lower()
        if name in drop:
            continue
        if name == "accept-encoding":
            has_accept_encoding = True
        forwarded.append((key, value))
    if not has_accept_encoding:
        forwarded.append((b"accept-encoding", b"identity"))
    return forwarded


def _response_headers(
    resp: httpx.Response, node_name: str, status_code: int
) -> list[tuple[bytes, bytes]]:
    """过滤上游响应头。

    与旧实现的关键区别：不再剥离 Content-Encoding / Content-Length。
    正文按原始字节透传，因此这两个头必须与正文保持一致；
    Content-Range、ETag 等也原样保留。
    """
    drop = set(_HOP_BY_HOP)
    drop |= _connection_tokens(resp.headers.get_list("connection"))

    items = [
        (key, value)
        for key, value in resp.headers.multi_items()
        if key.lower() not in drop
    ]
    # 204/304 没有正文，Content-Length 会被误解为待读取的正文长度。
    if status_code in (204, 304):
        items = [(k, v) for k, v in items if k.lower() != "content-length"]

    items.append(("x-gateway", "http-entry-gateway"))
    items.append(("x-upstream-node", node_name))
    return [
        (key.encode("latin-1"), value.encode("latin-1")) for key, value in items
    ]


def _partial_response_is_stale(
    request: Request, resp: httpx.Response
) -> bool:
    """判断上游返回的 206 是否与客户端的 If-Range 校验器不一致。

    只在「客户端带了 Range + If-Range、上游却给了 206」时调用。若无法证明
    该片段属于客户端持有的版本/表示，就视为不可拼接，由调用方改取整包。
    """
    if_range = (request.headers.get("if-range") or "").strip()
    if not if_range:
        return False

    # 弱校验器不能用于 If-Range（RFC 7233 §3.2）：只能当作不匹配。
    if if_range.startswith("W/"):
        return True

    if if_range.startswith('"'):
        etag = resp.headers.get("etag")
        # 上游没给强 ETag 就无法验证片段归属，保守地认为不可拼接。
        if etag is None:
            return True
        return etag.strip() != if_range

    # 日期形式的 If-Range：与 Last-Modified 精确比较
    last_modified = resp.headers.get("last-modified")
    if last_modified is None:
        return True
    try:
        from email.utils import parsedate_to_datetime

        want = parsedate_to_datetime(if_range)
        got = parsedate_to_datetime(last_modified)
    except (TypeError, ValueError):
        return True
    if want is None or got is None:
        return True
    return int(want.timestamp()) != int(got.timestamp())


# ----------------------------- 节点状态 -----------------------------

@dataclass
class NodeState:
    name: str
    base_url: str
    # 健康标志：只由探测任务（以及请求失败时的降级）写入
    healthy: bool = False
    # 排空标志：只由人工 drain/resume 写入，探测永不触碰
    draining: bool = False
    inflight: int = 0
    rr_hits: int = 0
    success_count: int = 0
    failure_count: int = 0
    aborted_count: int = 0
    last_probe_at: Optional[float] = None
    last_probe_ok: Optional[bool] = None
    last_probe_detail: str = "尚未探测"
    last_change_at: float = field(default_factory=time.time)

    def can_serve(self) -> bool:
        return self.healthy and not self.draining

    def snapshot(self) -> dict:
        return {
            "name": self.name,
            "base_url": self.base_url,
            "healthy": self.healthy,
            "draining": self.draining,
            "eligible": self.can_serve(),
            "inflight": self.inflight,
            "rr_hits": self.rr_hits,
            "success_count": self.success_count,
            "failure_count": self.failure_count,
            "aborted_count": self.aborted_count,
            "last_probe_at": self.last_probe_at,
            "last_probe_ok": self.last_probe_ok,
            "last_probe_detail": self.last_probe_detail,
        }


class Gateway:
    def __init__(self, nodes: list[NodeState]) -> None:
        self.nodes = nodes
        self._by_name = {n.name: n for n in nodes}
        # 一把条件变量保护所有节点状态；请求结束 / 排空等待都在其上通知
        self.cond = asyncio.Condition()
        self._rr = 0
        self.client: Optional[httpx.AsyncClient] = None
        self._probe_task: Optional[asyncio.Task] = None

    def get(self, name: str) -> Optional[NodeState]:
        return self._by_name.get(name)

    async def pick_node(self) -> Optional[NodeState]:
        """轮询选取健康且未排空的节点，并立即登记在途计数。"""
        async with self.cond:
            n = len(self.nodes)
            for offset in range(n):
                idx = (self._rr + offset) % n
                node = self.nodes[idx]
                if node.can_serve():
                    self._rr = (idx + 1) % n
                    node.inflight += 1
                    node.rr_hits += 1
                    return node
            return None

    async def release_node(self, node: NodeState, outcome: str) -> None:
        """归还在途计数并记录结局。

        outcome:
          * success —— 正文完整发给客户端（且上游状态 < 500）
          * aborted —— 客户端取消 / 网关取消，不归咎上游
          * error   —— 上游超时、连接失败、5xx 或下载流中断

        带有幂等保护：同一次登记只归还一次，避免异常路径重复递减导致负数。
        """
        async with self.cond:
            if node.inflight <= 0:
                # 防御性兜底：宁可少记一次，也不让计数变成负数
                return
            node.inflight -= 1
            if outcome == "success":
                node.success_count += 1
            elif outcome == "aborted":
                node.aborted_count += 1
            else:
                node.failure_count += 1
            # 在途归零可能让 drain 等待者满足条件
            self.cond.notify_all()

    async def mark_unhealthy(self, node: NodeState, detail: str) -> None:
        """请求失败时的即时降级；只改健康标志，不动 draining。"""
        async with self.cond:
            node.healthy = False
            node.last_probe_ok = False
            node.last_probe_detail = f"请求失败降级: {detail}"
            node.last_probe_at = time.time()
            node.last_change_at = time.time()

    async def probe_one(self, node: NodeState) -> None:
        """对单个节点做主动探测。成功只置 healthy=True，绝不解除 draining。"""
        assert self.client is not None
        try:
            resp = await self.client.get(
                f"{node.base_url}/", timeout=PROBE_TIMEOUT
            )
            ok = resp.status_code < 500
            detail = f"HTTP {resp.status_code}"
        except httpx.TimeoutException as exc:
            ok, detail = False, f"探测超时: {type(exc).__name__}"
        except httpx.RequestError as exc:
            ok, detail = False, f"探测连接错误: {type(exc).__name__}: {str(exc)[:100]}"

        async with self.cond:
            node.healthy = ok
            # 注意：这里刻意不修改 node.draining
            node.last_probe_at = time.time()
            node.last_probe_ok = ok
            node.last_probe_detail = detail
            node.last_change_at = time.time()

    async def probe_all(self) -> None:
        await asyncio.gather(*(self.probe_one(n) for n in self.nodes))

    async def _probe_loop(self) -> None:
        while True:
            try:
                await self.probe_all()
            except asyncio.CancelledError:
                raise
            except Exception as exc:  # 探测循环本身不能崩
                print(f"[probe-loop] unexpected error: {exc!r}")
            await asyncio.sleep(PROBE_INTERVAL)

    async def drain(
        self, node: NodeState, timeout: Optional[float]
    ) -> tuple[bool, int]:
        """置排空标志并等待在途清零。返回 (是否排空完成, 剩余在途数)。

        在途请求包含「已接流、正在下载」的请求：必须等它们完整结束或确认中止，
        绝不会因为排空而截断正文。
        """
        loop = asyncio.get_running_loop()
        deadline = None if timeout is None else loop.time() + max(timeout, 0.0)
        async with self.cond:
            node.draining = True
            node.last_change_at = time.time()
            while node.inflight > 0:
                if deadline is None:
                    await self.cond.wait()
                    continue
                remaining = deadline - loop.time()
                if remaining <= 0:
                    return False, node.inflight
                # asyncio.Condition.wait 不支持 timeout，用 wait_for 限时等待
                try:
                    await asyncio.wait_for(self.cond.wait(), timeout=remaining)
                except asyncio.TimeoutError:
                    pass  # 回到循环重新计算剩余时间 / 在途数
            return True, 0

    async def resume(self, node: NodeState) -> None:
        """恢复接流：先清排空并保守置为不健康，再立即探测，由探测决定能否接流。"""
        async with self.cond:
            node.draining = False
            # 恢复不绕过故障探测：探测结论出来前一律不接流，杜绝状态窗口
            node.healthy = False
            node.last_probe_ok = None
            node.last_probe_detail = "恢复接流，等待首次探测确认"
            node.last_change_at = time.time()
        await self.probe_one(node)


# ----------------------------- 流式响应 -----------------------------

class ProxyStreamingResponse(StreamingResponse):
    """把上游原始字节边收边发，并把「在途计数」与流的真实结局绑定。

    * 只有最终空 body 成功发给客户端后才算 success；
    * 客户端断开 / 任务取消 -> aborted，不标记上游故障；
    * 上游读流异常 -> error，立刻降级该节点；
    * 三条路径都在 finally 里 aclose 上游响应并只归还一次计数，
      排空等待者据此被唤醒，不会遗留在途数。
    """

    def __init__(
        self,
        upstream_resp: httpx.Response,
        node: NodeState,
        gateway: Gateway,
        status_code: int,
        raw_headers: list[tuple[bytes, bytes]],
    ) -> None:
        super().__init__(self._iter_upstream())
        self.status_code = status_code
        self.raw_headers = raw_headers
        self.upstream_resp = upstream_resp
        self.node = node
        self.gateway = gateway
        self.completed = False
        self.upstream_error: Optional[BaseException] = None
        self._released = False

    async def _iter_upstream(self) -> AsyncIterator[bytes]:
        try:
            # aiter_raw：不自动解压，正文与上游 Content-Encoding/ETag 严格对应
            async for chunk in self.upstream_resp.aiter_raw():
                yield chunk
        except (asyncio.CancelledError, GeneratorExit):
            # 客户端断开 / 响应被取消：不是上游故障
            raise
        except Exception as exc:
            self.upstream_error = exc
            raise

    async def stream_response(self, send) -> None:
        await super().stream_response(send)
        # 只有最后一个空 body 成功送出后才算完整下载
        self.completed = True

    async def __call__(self, scope, receive, send) -> None:
        try:
            await super().__call__(scope, receive, send)
        finally:
            # 客户端断开 / 任务取消时也必须把计数归还，否则排空会永远等不到；
            # shield 保证收尾（关闭上游连接 + release）不会被取消打断。
            with CancelScope(shield=True):
                await self._finalize()

    async def _finalize(self) -> None:
        if self._released:
            return
        self._released = True
        # 先关闭生成器，确保取消路径上不会留下未回收的上游读循环
        aclose = getattr(self.body_iterator, "aclose", None)
        if aclose is not None:
            try:
                await aclose()
            except Exception:
                pass
        try:
            await self.upstream_resp.aclose()
        except Exception:
            pass

        if self.upstream_error is not None:
            await self.gateway.mark_unhealthy(
                self.node,
                "下载流中断: "
                f"{type(self.upstream_error).__name__}: "
                f"{str(self.upstream_error)[:100]}",
            )
            outcome = "error"
        elif self.completed:
            outcome = "success" if self.status_code < 500 else "error"
        else:
            # 头/正文尚未完整发完，客户端已取消或网关被取消
            outcome = "aborted"
        await self.gateway.release_node(self.node, outcome)


# ----------------------------- 应用生命周期 -----------------------------

gateway = Gateway([NodeState(name, url) for name, url in _parse_upstreams(UPSTREAMS_RAW)])


@asynccontextmanager
async def lifespan(app: FastAPI):
    async with httpx.AsyncClient() as client:
        gateway.client = client
        # 启动先做一轮探测，避免把流量打到未知状态的节点
        await gateway.probe_all()
        gateway._probe_task = asyncio.create_task(gateway._probe_loop())
        try:
            yield
        finally:
            if gateway._probe_task:
                gateway._probe_task.cancel()
                try:
                    await gateway._probe_task
                except asyncio.CancelledError:
                    pass


app = FastAPI(
    title="http-entry-gateway",
    version="1.2.0",
    description=(
        "仅转发 GET 的入口网关：轮询健康且未排空的上游，支持排空/恢复/状态管理；"
        "透传 Range/If-Range/Accept-Encoding，200/206 的 identity/gzip 正文与"
        "Content-Encoding/Content-Range/强 ETag 保持一致；下载边收边发，"
        "排空等待在途流结束或中止。"
    ),
    lifespan=lifespan,
)


# ----------------------------- 转发接口 -----------------------------

@app.get("/", tags=["meta"])
async def root() -> dict:
    return {
        "service": "http-entry-gateway",
        "proxy": "GET /proxy/{path} 仅支持 GET",
        "resume": "透传 Range / If-Range / Accept-Encoding，原始字节流式转发",
        "admin": [
            "GET  /admin/status",
            "POST /admin/nodes/{name}/drain?timeout=",
            "POST /admin/nodes/{name}/resume",
            "POST /admin/probe",
        ],
    }


def _target_url(node: NodeState, request: Request, path: str) -> str:
    """拼上游 URL，尽量保留客户端原始 path 百分号编码与查询串。

    ASGI 的 ``raw_path`` 保留百分号编码；路由参数 ``path`` 已被解码。
    优先用 raw_path 中去掉 root_path 与 ``/proxy/`` 前缀的部分，避免对
    ``%2F`` 之类做二次编码/解码；拿不到时退回已解码的路径。
    """
    raw_path = request.scope.get("raw_path")
    upstream_path = path
    if raw_path:
        decoded = raw_path.decode("latin-1")
        root_path = request.scope.get("root_path", "") or ""
        if root_path and decoded.startswith(root_path):
            decoded = decoded[len(root_path):]
        prefix = "/proxy/"
        if decoded == "/proxy":
            upstream_path = ""
        elif decoded.startswith(prefix):
            upstream_path = decoded[len(prefix):]
    url = f"{node.base_url}/{upstream_path}"
    query = request.scope.get("query_string", b"")
    if query:
        url = f"{url}?{query.decode('latin-1')}"
    return url


async def _open_upstream(
    url: str, headers: list[tuple[bytes, bytes]]
) -> httpx.Response:
    assert gateway.client is not None
    req = gateway.client.build_request(
        "GET", url, headers=headers, timeout=REQUEST_TIMEOUT
    )
    return await gateway.client.send(req, stream=True)


@app.get("/proxy/{path:path}", tags=["proxy"])
async def proxy(
    path: str,
    request: Request,
    # 以下三个头只用于在 /docs 中显式展示与填写；实际转发仍以 request.headers
    # 的原始头为准，保证大小写、重复值与缺失语义都不被改写。
    range_header: Optional[str] = Header(
        None, alias="Range", description="断点续传区间，如 bytes=1000-"
    ),
    if_range: Optional[str] = Header(
        None, alias="If-Range", description="续传校验器（强 ETag 或日期）"
    ),
    accept_encoding: Optional[str] = Header(
        None, alias="Accept-Encoding", description="期望表示，如 gzip 或 identity"
    ),
):
    node = await gateway.pick_node()
    if node is None:
        return JSONResponse(
            status_code=503,
            content={
                "error": "no_eligible_upstream",
                "detail": "当前没有健康且未排空的上游节点可接流",
            },
        )

    # ---- 建立上游响应（此时还没有任何正文发给客户端）----
    # 在途计数与上游响应关闭统一由 finally 处理；一旦成功交给
    # ProxyStreamingResponse，则由响应对象在流真正结束时接管并只归还一次。
    upstream_resp: Optional[httpx.Response] = None
    outcome = "error"
    handed_off = False
    try:
        # URL / 头构造也放在 try 内：任何异常都必须归还已登记的在途计数
        target_url = _target_url(node, request, path)
        forward_headers = _forward_request_headers(request)
        try:
            upstream_resp = await _open_upstream(target_url, forward_headers)
        except asyncio.CancelledError:
            outcome = "aborted"
            raise
        except httpx.TimeoutException as exc:
            await gateway.mark_unhealthy(node, f"请求超时 {type(exc).__name__}")
            return JSONResponse(
                status_code=504,
                content={"error": "upstream_timeout", "node": node.name},
            )
        except httpx.RequestError as exc:
            await gateway.mark_unhealthy(
                node, f"{type(exc).__name__}: {str(exc)[:100]}"
            )
            return JSONResponse(
                status_code=502,
                content={"error": "upstream_unreachable", "node": node.name},
            )
        except Exception as exc:
            await gateway.mark_unhealthy(
                node, f"{type(exc).__name__}: {str(exc)[:100]}"
            )
            return JSONResponse(
                status_code=502,
                content={"error": "proxy_error", "node": node.name},
            )

        status = upstream_resp.status_code
        # 5xx 视为上游故障：如实透传状态码并降级，绝不虚报成功
        if status >= 500:
            await gateway.mark_unhealthy(node, f"上游返回 HTTP {status}")

        # If-Range 兜底：客户端给了条件，上游却返回了无法证明属于该条件的
        # 206 片段（ETag/日期不一致，或缺少校验器）。此时绝不能把片段交给
        # 客户端拼接（可能是另一版本/编码），丢弃它并按客户端条件改取整包。
        if (
            status == 206
            and request.headers.get("range")
            and _partial_response_is_stale(request, upstream_resp)
        ):
            await upstream_resp.aclose()
            upstream_resp = None
            full_headers = [
                (k, v)
                for k, v in forward_headers
                if k.lower() not in (b"range", b"if-range")
            ]
            try:
                upstream_resp = await _open_upstream(target_url, full_headers)
            except asyncio.CancelledError:
                raise
            except httpx.TimeoutException as exc:
                await gateway.mark_unhealthy(
                    node, f"整包重取超时 {type(exc).__name__}"
                )
                return JSONResponse(
                    status_code=504,
                    content={"error": "upstream_timeout", "node": node.name},
                )
            except httpx.RequestError as exc:
                await gateway.mark_unhealthy(
                    node, f"整包重取失败 {type(exc).__name__}: {str(exc)[:100]}"
                )
                return JSONResponse(
                    status_code=502,
                    content={"error": "upstream_unreachable", "node": node.name},
                )
            status = upstream_resp.status_code
            if status >= 500:
                await gateway.mark_unhealthy(node, f"上游返回 HTTP {status}")
            if status == 206:
                # 去掉 Range 后仍然只给片段：说明上游无法提供同一版本的整包。
                # 与其让客户端把片段拼到旧数据上，不如明确失败。
                await gateway.mark_unhealthy(node, "整包重取仍返回 206 片段")
                try:
                    await upstream_resp.aclose()
                except Exception:
                    pass
                upstream_resp = None
                return JSONResponse(
                    status_code=502,
                    content={
                        "error": "upstream_inconsistent_partial",
                        "detail": "上游在无条件整包请求下仍返回 206，拒绝拼接不同版本片段",
                        "node": node.name,
                    },
                )

        response = ProxyStreamingResponse(
            upstream_resp=upstream_resp,
            node=node,
            gateway=gateway,
            status_code=status,
            raw_headers=_response_headers(upstream_resp, node.name, status),
        )
        handed_off = True
        return response

    except asyncio.CancelledError:
        outcome = "aborted"
        raise
    finally:
        if not handed_off:
            # 取消路径上也要保证归还计数，否则排空永远等不到；
            # shield 避免收尾过程本身被再次取消。
            with CancelScope(shield=True):
                if upstream_resp is not None:
                    try:
                        await upstream_resp.aclose()
                    except Exception:
                        pass
                # 响应对象未接管时，由这里归还一次
                await gateway.release_node(node, outcome)


# 非 GET 方法访问转发路径：FastAPI 自动返回 405 Method Not Allowed


# ----------------------------- 管理接口 -----------------------------

@app.get("/admin/status", tags=["admin"])
async def admin_status() -> dict:
    async with gateway.cond:
        return {
            "probe_interval": PROBE_INTERVAL,
            "request_timeout": REQUEST_TIMEOUT,
            "nodes": [n.snapshot() for n in gateway.nodes],
            "eligible_nodes": [n.name for n in gateway.nodes if n.can_serve()],
        }


@app.post("/admin/nodes/{name}/drain", tags=["admin"])
async def admin_drain(name: str, timeout: Optional[float] = DRAIN_DEFAULT_TIMEOUT):
    """排空节点：立即停止分配新请求，并阻塞等待在途请求全部结束。

    只有在途数归零才返回 drained=true；超时仍有在途请求时返回 202，
    drained=false 且节点继续保持排空状态。在途下载流只有完整结束或确认
    中止后才归还计数，排空不会截断正在传输的正文。
    """
    node = gateway.get(name)
    if node is None:
        return JSONResponse(status_code=404, content={"error": "unknown_node", "name": name})

    drained, inflight = await gateway.drain(node, timeout)
    body = {
        "node": name,
        "draining": True,
        "drained": drained,
        "inflight": inflight,
        "detail": "在途请求已全部结束" if drained else "等待在途请求结束超时，节点仍处于排空中",
    }
    return JSONResponse(status_code=200 if drained else 202, content=body)


@app.post("/admin/nodes/{name}/resume", tags=["admin"])
async def admin_resume(name: str):
    node = gateway.get(name)
    if node is None:
        return JSONResponse(status_code=404, content={"error": "unknown_node", "name": name})

    await gateway.resume(node)
    snap = node.snapshot()
    return {
        "node": name,
        "draining": False,
        "healthy": snap["healthy"],
        "eligible": snap["eligible"],
        "last_probe_detail": snap["last_probe_detail"],
        "detail": "已解除排空；是否可接流以健康探测结论为准",
    }


@app.post("/admin/probe", tags=["admin"])
async def admin_probe() -> dict:
    """手动触发一轮探测（探测不会改变任何节点的排空标志）。"""
    await gateway.probe_all()
    async with gateway.cond:
        return {"nodes": [n.snapshot() for n in gateway.nodes]}
