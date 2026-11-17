"""模拟上游服务：可产生慢请求、可被手动置为故障模式，并提供可演示的下载资源。

管理接口（仅用于测试/演练，不经过网关）：
  GET  /control/state                查看模式、版本、在途请求与下载计数
  POST /control/mode?mode=...        切换模式: healthy | slow | error | hang
  POST /control/version?version=...  切换资源版本（ETag 随之变化）
  POST /control/if_range?enforce=... 是否严格执行 If-Range（false 时故意返回错版本 206）

业务接口:
  GET  /download?delay=&chunk=&fail_after=
                                     可下载资源：支持 gzip、Range、If-Range、
                                     强 ETag；delay 控制逐块间隔（验证边收边发），
                                     fail_after 在发送若干字节后中断（验证上游异常）
  GET  /slow?seconds=N               延迟 N 秒后返回（慢请求）
  GET  /echo                         回显请求信息
  GET  /flaky                        按当前模式返回 200 或 500
  GET  /                             健康信息

下载资源的语义：
  * identity 与 gzip 是两种表示，各自的 ETag 都是强 ETag（按表示字节哈希）；
  * 206 的正文、Content-Range、Content-Encoding、Content-Length 与 ETag 同属
    一种表示，绝不混用；
  * If-Range 使用实体标签时必须强匹配当前表示，否则忽略 Range 返回整包 200；
  * 版本变化后 ETag 变化，旧版本的条件续传请求会自然退化为整包。
"""
from __future__ import annotations

import asyncio
import hashlib
import os
import random
import time
from contextlib import asynccontextmanager
from email.utils import formatdate
from typing import Optional

from fastapi import FastAPI, Query, Request
from fastapi.responses import JSONResponse, Response, StreamingResponse

# 节点运行模式（演示用的全局状态）
_mode = "healthy"
_inflight = 0
_started = time.time()
_node_id = "unknown"

# 下载资源状态
_resource_version = "v1"
_resource_size = 262144
_last_modified = time.time()
_enforce_if_range = True
_downloads_started = 0
_downloads_completed = 0
_downloads_cancelled = 0
_downloads_failed = 0


@asynccontextmanager
async def lifespan(app: FastAPI):
    global _node_id, _resource_size, _resource_version, _last_modified
    _node_id = os.environ.get("NODE_ID", "unknown")
    _resource_version = os.environ.get("RESOURCE_VERSION", "v1")
    _resource_size = int(os.environ.get("RESOURCE_SIZE", "262144"))
    _last_modified = time.time()
    yield


app = FastAPI(title="mock-upstream", version="1.2.0", lifespan=lifespan)


# ----------------------------- 资源生成 -----------------------------

_content_cache: dict[tuple[str, int], bytes] = {}
_encoded_cache: dict[tuple[str, int, str], bytes] = {}
_etag_cache: dict[tuple[str, int, str], str] = {}


def _identity_bytes(version: str, size: int) -> bytes:
    """确定性生成可压缩的资源内容（版本不同 -> 内容与 ETag 不同）。"""
    key = (version, size)
    cached = _content_cache.get(key)
    if cached is not None:
        return cached
    rng = random.Random(f"{version}:{size}")
    lines: list[bytes] = []
    total = 0
    idx = 0
    while total < size:
        digest = hashlib.sha256(f"{version}:{idx}".encode()).digest()
        line = (
            f"{version}|{idx:08d}|".encode()
            + digest
            + b"|"
            + bytes(rng.randrange(32, 127) for _ in range(40))
            + b"\n"
        )
        lines.append(line)
        total += len(line)
        idx += 1
    data = b"".join(lines)[:size]
    _content_cache[key] = data
    return data


def _encoded_bytes(version: str, size: int, encoding: str) -> bytes:
    key = (version, size, encoding)
    cached = _encoded_cache.get(key)
    if cached is not None:
        return cached
    identity = _identity_bytes(version, size)
    if encoding == "gzip":
        import gzip

        data = gzip.compress(identity, compresslevel=6, mtime=0)
    else:
        data = identity
    _encoded_cache[key] = data
    return data


def _etag(version: str, size: int, encoding: str) -> str:
    """强 ETag：按「该表示的完整字节」计算，identity/gzip 各自独立。"""
    key = (version, size, encoding)
    cached = _etag_cache.get(key)
    if cached is not None:
        return cached
    digest = hashlib.sha256(_encoded_bytes(version, size, encoding)).hexdigest()[:32]
    value = f'"{encoding}-{version}-{digest}"'
    _etag_cache[key] = value
    return value


def _choose_encoding(header: Optional[str]) -> Optional[str]:
    """按 q 值选择表示；两种都被显式拒绝时返回 None（由调用方回 406）。"""
    if header is None or not header.strip():
        return "identity"

    qualities: dict[str, float] = {}
    star_q: Optional[float] = None
    for part in header.split(","):
        item = part.strip()
        if not item:
            continue
        name, _, params = part.partition(";")
        name = name.strip().lower()
        q = 1.0
        for param in params.split(";"):
            param = param.strip()
            if param.lower().startswith("q="):
                try:
                    q = float(param[2:])
                except ValueError:
                    q = 0.0
        if name == "*":
            star_q = q
        else:
            qualities[name] = q

    def effective(name: str, default: float) -> float:
        if name in qualities:
            return qualities[name]
        if star_q is not None:
            return star_q
        return default

    identity_explicit = "identity" in qualities
    gzip_explicit = "gzip" in qualities
    identity_q = qualities.get("identity", 1.0 if star_q is None else star_q)
    gzip_q = qualities.get("gzip", star_q if star_q is not None else 0.0)

    if gzip_q <= 0 and identity_q <= 0:
        return None
    # 客户端明确点名 gzip、且没有点名 identity 时按它要的来
    if gzip_explicit and gzip_q > 0 and not identity_explicit:
        return "gzip"
    if identity_q > 0 and identity_q >= gzip_q:
        return "identity"
    return "gzip" if gzip_q > 0 else "identity"


def _parse_range(header: Optional[str], total: int):
    """解析单段 Range。返回 (start, end) / None(忽略) / 'unsatisfiable'。"""
    if not header:
        return None
    value = header.strip()
    if not value.lower().startswith("bytes="):
        return None
    spec = value[6:].strip()
    if "," in spec:  # 多段：本模拟服务不支持，按 RFC 允许的方式忽略
        return None
    first, sep, last = spec.partition("-")
    if not sep:
        return None
    first, last = first.strip(), last.strip()
    try:
        if first == "":
            if last == "":
                return None
            suffix = int(last)
            if suffix <= 0:
                return "unsatisfiable"
            start = max(total - suffix, 0)
            end = total - 1
        else:
            start = int(first)
            end = int(last) if last else total - 1
    except ValueError:
        return None
    if start < 0:
        return None
    if start >= total:
        return "unsatisfiable"
    if last and end < start:
        return None
    return start, min(end, total - 1)


def _if_range_matches(header: Optional[str], etag: str, last_modified: float) -> bool:
    """If-Range 只有强校验器匹配才允许 206；弱标签/日期不匹配一律整包。"""
    if header is None:
        return True
    value = header.strip()
    if value.startswith('"') or value.startswith("W/"):
        if value.startswith("W/"):
            return False
        return value == etag
    # 日期形式：与 Last-Modified 精确比较（RFC 7233 要求强校验）
    try:
        from email.utils import parsedate_to_datetime

        when = parsedate_to_datetime(value)
        if when is None:
            return False
        return int(when.timestamp()) == int(last_modified)
    except Exception:
        return False


def _if_none_match_matches(header: Optional[str], etag: str) -> bool:
    if not header:
        return False
    if header.strip() == "*":
        return True
    for item in header.split(","):
        if item.strip() == etag:
            return True
    return False


def _representation_headers(encoding: str, etag: str, total: int) -> dict:
    headers = {
        "ETag": etag,
        "Last-Modified": formatdate(_last_modified, usegmt=True),
        "Accept-Ranges": "bytes",
        "Cache-Control": "no-store",
        "Content-Disposition": f'attachment; filename="resource-{_resource_version}.bin"',
        "Content-Type": "application/octet-stream",
        "Content-Length": str(total),
        "Vary": "Accept-Encoding",
    }
    if encoding == "gzip":
        headers["Content-Encoding"] = "gzip"
    return headers


async def _stream_bytes(
    data: bytes, chunk_size: int, delay: float, fail_after: Optional[int], gzip_encoding: bool
):
    global _downloads_completed, _downloads_cancelled, _downloads_failed
    sent = 0
    try:
        for offset in range(0, len(data), max(chunk_size, 1)):
            piece = data[offset:offset + max(chunk_size, 1)]
            if fail_after is not None and sent + len(piece) >= fail_after:
                await asyncio.sleep(0)
                yield piece[: max(fail_after - sent, 0)]
                raise RuntimeError(
                    f"模拟上游下载中断（已发送 {fail_after} 字节，编码={gzip_encoding}）"
                )
            if delay > 0:
                await asyncio.sleep(delay)
            yield piece
            sent += len(piece)
        _downloads_completed += 1
    except asyncio.CancelledError:
        _downloads_cancelled += 1
        raise
    except GeneratorExit:
        # 客户端在 Starlette 侧关闭异步生成器时走这里
        _downloads_cancelled += 1
        raise
    except Exception:
        _downloads_failed += 1
        raise


@app.get("/download")
async def download(
    request: Request,
    delay: float = Query(0.0, ge=0, le=5),
    chunk: int = Query(65536, ge=1, le=1048576),
    fail_after: Optional[int] = Query(None, ge=0),
):
    """可演示的资源下载：gzip/identity、Range/If-Range、强 ETag、逐块流式发送。"""
    global _downloads_started
    _downloads_started += 1

    encoding = _choose_encoding(request.headers.get("accept-encoding"))
    if encoding is None:
        return JSONResponse(
            status_code=406,
            content={
                "node": _node_id,
                "error": "no_acceptable_representation",
                "available": ["gzip", "identity"],
            },
        )
    data = _encoded_bytes(_resource_version, _resource_size, encoding)
    total = len(data)
    etag = _etag(_resource_version, _resource_size, encoding)

    headers = _representation_headers(encoding, etag, total)

    # If-None-Match：命中即 304（无正文）
    if _if_none_match_matches(request.headers.get("if-none-match"), etag):
        not_modified = {
            k: v
            for k, v in headers.items()
            if k.lower() in ("etag", "last-modified", "content-encoding", "accept-ranges")
        }
        return Response(status_code=304, headers=not_modified)

    range_header = request.headers.get("range")
    if_range = request.headers.get("if-range")

    # If-Range 不匹配 -> 忽略 Range，返回当前表示的整包 200
    if range_header and if_range is not None and _enforce_if_range:
        if not _if_range_matches(if_range, etag, _last_modified):
            range_header = None

    parsed = _parse_range(range_header, total)
    if parsed == "unsatisfiable":
        return Response(
            status_code=416,
            headers={"Content-Range": f"bytes */{total}", "Accept-Ranges": "bytes"},
        )

    if parsed is not None:
        start, end = parsed
        body = data[start:end + 1]
        headers["Content-Range"] = f"bytes {start}-{end}/{total}"
        headers["Content-Length"] = str(len(body))
        status = 206
    else:
        body = data
        status = 200

    stream = _stream_bytes(
        body, chunk, delay, fail_after, encoding == "gzip"
    )
    return StreamingResponse(stream, status_code=status, headers=headers)


# ----------------------------- 其余模拟接口 -----------------------------

@app.get("/")
async def root() -> JSONResponse:
    """健康端点：如实反映节点模式。

    error -> 503（探测据此判定节点不健康）；hang -> 延迟（探测超时判定）；
    其余 -> 200。注意控制面状态请查 /control/state，该接口不受模式影响。
    """
    if _mode == "error":
        return JSONResponse(
            status_code=503,
            content={"node": _node_id, "mode": _mode, "inflight": _inflight,
                     "error": "upstream in error mode"},
        )
    if _mode == "hang":
        await asyncio.sleep(120)
    return JSONResponse(
        status_code=200,
        content={
            "node": _node_id,
            "mode": _mode,
            "version": _resource_version,
            "inflight": _inflight,
            "uptime": round(time.time() - _started, 2),
        },
    )


@app.get("/echo-path/{rest:path}")
async def echo_path(rest: str, request: Request) -> dict:
    """回显解码后的子路径与原始请求目标，用于验证网关不改写百分号编码。"""
    return {
        "node": _node_id,
        "rest": rest,
        "raw_path": request.scope.get("raw_path", b"").decode("latin-1"),
        "query": request.url.query,
    }


@app.get("/echo")
async def echo(request: Request) -> dict:
    return {
        "node": _node_id,
        "path": "/echo",
        "query_params": dict(request.query_params),
        "headers": {k: v for k, v in request.headers.items()},
    }


@app.get("/slow")
async def slow(seconds: float = Query(2.0, ge=0, le=60)) -> JSONResponse:
    """慢请求：用于验证排空期间在途请求不被截断。"""
    global _inflight
    _inflight += 1
    started = time.time()
    try:
        await asyncio.sleep(seconds)
        if _mode == "error":
            return JSONResponse(
                status_code=500,
                content={"node": _node_id, "error": "upstream in error mode"},
            )
        return JSONResponse(
            status_code=200,
            content={
                "node": _node_id,
                "path": "/slow",
                "slept": round(time.time() - started, 3),
                "requested": seconds,
            },
        )
    finally:
        _inflight -= 1


@app.get("/flaky")
async def flaky() -> JSONResponse:
    """按模式返回：error -> 500；hang -> 挂起（由网关超时兜底）；其余 -> 200。"""
    if _mode == "error":
        return JSONResponse(
            status_code=500,
            content={"node": _node_id, "error": "upstream in error mode"},
        )
    if _mode == "hang":
        # 挂足够久，让网关的请求超时先触发
        await asyncio.sleep(120)
    return JSONResponse(status_code=200, content={"node": _node_id, "ok": True})


@app.get("/control/state")
async def control_state() -> dict:
    return {
        "node": _node_id,
        "mode": _mode,
        "inflight": _inflight,
        "version": _resource_version,
        "resource_size": _resource_size,
        "last_modified": _last_modified,
        "enforce_if_range": _enforce_if_range,
        "downloads_started": _downloads_started,
        "downloads_completed": _downloads_completed,
        "downloads_cancelled": _downloads_cancelled,
        "downloads_failed": _downloads_failed,
        "etags": {
            "identity": _etag(_resource_version, _resource_size, "identity"),
            "gzip": _etag(_resource_version, _resource_size, "gzip"),
        },
    }


@app.post("/control/mode")
async def set_mode(mode: str = Query(..., pattern="^(healthy|slow|error|hang)$")) -> dict:
    global _mode
    old = _mode
    _mode = mode
    return {"node": _node_id, "previous_mode": old, "mode": _mode}


@app.post("/control/version")
async def set_version(version: str = Query(..., min_length=1, max_length=64)) -> dict:
    """切换资源版本：内容与 ETag 一起变化，模拟滚动发布后的新对象。"""
    global _resource_version, _last_modified
    old = _resource_version
    _resource_version = version
    _last_modified = time.time()
    # 让同版本号也可能对应新内容；缓存按版本号清理即可
    _content_cache.pop((version, _resource_size), None)
    for enc in ("identity", "gzip"):
        _encoded_cache.pop((version, _resource_size, enc), None)
        _etag_cache.pop((version, _resource_size, enc), None)
    return {"node": _node_id, "previous_version": old, "version": _resource_version}


@app.post("/control/if_range")
async def set_if_range(enforce: bool = Query(True)) -> dict:
    """enforce=false 时故意不执行 If-Range，返回旧版本的 206 片段。

    用于验证网关自身的兜底：遇到 ETag 与 If-Range 不一致的 206 时必须改取整包。
    """
    global _enforce_if_range
    _enforce_if_range = enforce
    return {"node": _node_id, "enforce_if_range": _enforce_if_range}
