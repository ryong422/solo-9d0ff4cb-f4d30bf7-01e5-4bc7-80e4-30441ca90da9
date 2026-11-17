# HTTP 入口网关（流式转发 / 断点续传 / 优雅排空 / 健康探测）

滚动更新场景下的入口网关：运维人员先排空待停机实例，使新请求不再进入，
同时保证在途长请求（包括大文件下载）完整取回原响应，全部结束后才报告排空完成。

网关转发大文件时**不解压、不重组**上游正文，`Range` / `If-Range` /
`Accept-Encoding` 原样透传，identity 与 gzip 两种表示的 `200/206` 响应中
正文、`Content-Encoding`、`Content-Range`、`Content-Length` 与强 `ETag`
始终互相一致，断点续传可以安全拼接。

技术栈：**FastAPI + httpx**，由 **Docker Compose** 启动 1 个网关 + 2 个可模拟
慢请求 / 故障 / 版本切换的上游。

## 目录结构

```
.
├── docker-compose.yml      # 编排：gateway + upstream1 + upstream2
├── gateway/
│   ├── app.py              # 网关：流式 GET 转发、轮询、探测、排空/恢复/状态
│   ├── requirements.txt
│   └── Dockerfile
├── upstream/
│   ├── app.py              # 模拟上游：下载资源 / slow / flaky / 故障与版本控制
│   ├── requirements.txt
│   └── Dockerfile
└── tests/
    └── self_test.py        # 本地端到端自测（24 组场景，100 项断言）
```

## 一键启动

```bash
docker compose up --build
# 网关:        http://localhost:18080
# 上游 node1:  http://localhost:18081
# 上游 node2:  http://localhost:18082
# 交互文档:    http://localhost:18080/docs
```

网关环境变量（见 `docker-compose.yml`）：

| 变量 | 默认 | 含义 |
| --- | --- | --- |
| `UPSTREAMS` | `node1=http://upstream1:8000,node2=http://upstream2:8000` | 上游列表 `name=url` |
| `PROBE_INTERVAL` | `2.0` | 周期探测间隔（秒） |
| `PROBE_TIMEOUT` | `1.5` | 探测超时（秒） |
| `REQUEST_TIMEOUT` | `15.0` | 转发请求超时（秒，连接与单次读取共用） |
| `DRAIN_DEFAULT_TIMEOUT` | `30.0` | 排空 API 默认等待上限（秒） |

上游环境变量：`NODE_ID`、`RESOURCE_VERSION`（默认 `v1`）、`RESOURCE_SIZE`
（默认 `262144` 字节）。

## API 一览（均可在 /docs 直接操作）

转发（仅 GET）：

```
GET /proxy/{path}      # 轮询转发到健康且未排空的节点，透传查询串与响应头
                       # 透传 Range / If-Range / Accept-Encoding 等端到端头
                       # （/docs 中这三个头可直接填写，便于演示续传）
                       # 正文按原始字节边收边发（不解压、不整包缓冲）
                       # 无可用节点 -> 503；上游超时 -> 504；连不上 -> 502
                       # 非 GET 方法 -> 405
```

管理：

```
GET  /admin/status                     # 全部节点健康/排空/在途/计数/最近探测
POST /admin/nodes/{name}/drain?timeout=# 排空：立即停接新流，阻塞到在途清零
                                       #   在途归零 -> 200 drained=true
                                       #   超时仍有在途 -> 202 drained=false
POST /admin/nodes/{name}/resume        # 恢复：清排空，立即探测，由探测决定能否接流
POST /admin/probe                      # 手动触发一轮探测
```

`/admin/status` 每个节点提供 `inflight`、`success_count`、`failure_count`、
`aborted_count`：客户端取消计入 `aborted_count`，不污染成功/失败统计。

上游模拟控制（演练用，直连上游端口，不经过网关）：

```
GET  /control/state                # 模式、版本、在途、下载计数、两种表示的 ETag
POST /control/mode?mode=           # healthy | slow | error | hang
POST /control/version?version=v2   # 切换资源版本（内容与 ETag 一起变化）
POST /control/if_range?enforce=false # 故意忽略 If-Range，返回错版本 206（演练网关兜底）
GET  /download?delay=&chunk=&fail_after=
                                   # 可下载资源：gzip/identity、Range/If-Range、
                                   # 强 ETag、逐块发送、可模拟中途断开
GET  /slow?seconds=N               # 慢请求（验证在途不被截断）
GET  /flaky                        # 按模式返回 200 / 500 / 挂起
GET  /                             # 健康端点（error->503, hang->挂起）
```

## 典型演练

```bash
# 1. 发一个慢请求（10 秒），在另一终端立刻排空 node2
curl "http://localhost:18080/proxy/slow?seconds=10" &
curl -X POST "http://localhost:18080/admin/nodes/node2/drain?timeout=30"
# 现象：drain 请求阻塞，约 10 秒后才返回 drained=true；慢请求拿到完整 200

# 2. 让 node1 进入故障模式，观察探测自动摘除
curl -X POST "http://localhost:18081/control/mode?mode=error"
sleep 3
curl http://localhost:18080/admin/status      # node1 healthy=false

# 3. 故障未消除时恢复 node1：不会绕过探测，节点仍不可接流
curl -X POST http://localhost:18080/admin/nodes/node1/resume
# eligible=false；上游修好后经周期探测自动恢复接流

# 4. 大文件下载 + 断点续传（gzip 表示）
curl -D - -H 'Accept-Encoding: gzip' -o /tmp/full.gz \
     http://localhost:18080/proxy/download
ETAG=$(curl -sI -H 'Accept-Encoding: gzip' \
     http://localhost:18080/proxy/download | tr -d '\r' | awk -F': ' 'tolower($1)=="etag"{print $2}')
curl -D - -H 'Accept-Encoding: gzip' -H "If-Range: $ETAG" \
     -H 'Range: bytes=0-99999' -o /tmp/part1.gz \
     http://localhost:18080/proxy/download
curl -D - -H 'Accept-Encoding: gzip' -H "If-Range: $ETAG" \
     -H 'Range: bytes=100000-' -o /tmp/part2.gz \
     http://localhost:18080/proxy/download
cat /tmp/part1.gz /tmp/part2.gz | cmp - /tmp/full.gz   # 应完全一致

# 5. 节点切换遇到不同版本：旧 ETag 续传退回整包，不拼接旧片段
curl -X POST http://localhost:18082/control/version?version=v2
curl -X POST "http://localhost:18080/admin/nodes/node1/drain?timeout=5"
# 此时 node2 的 ETag 已变；用旧 ETag 发 Range 请求
curl -D - -H 'Accept-Encoding: gzip' -H "If-Range: $ETAG" \
     -H 'Range: bytes=100000-' http://localhost:18080/proxy/download -o /tmp/new.gz
# 现象：200 + 新的 ETag + 无 Content-Range（整包），不是可拼接的 206

# 6. 下载中排空：drain 等到流真正发完
curl -o /tmp/big.bin "http://localhost:18080/proxy/download?delay=0.02&chunk=16384" &
curl -X POST "http://localhost:18080/admin/nodes/node2/drain?timeout=30"
# 现象：drain 阻塞到下载结束才 drained=true，下载内容完整

# 7. 客户端中途取消：在途计数立刻归零，排空不会卡住
curl --max-time 0.5 -o /tmp/partial.bin \
     "http://localhost:18080/proxy/download?delay=0.1&chunk=8192" || true
curl http://localhost:18080/admin/status      # inflight=0, aborted_count+1
```

## 关键设计与并发正确性

- **正文零改写**：响应使用 `httpx.Response.aiter_raw()` 读上游原始字节并
  通过 `StreamingResponse` 边收边发；不调用 `.content` / `.aiter_bytes()`，
  因此不会触发 httpx 的自动解压，也不会出现「解压了正文却保留
  `Content-Encoding: gzip` 和压缩版强 ETag」的错位。
- **头部与表示严格对应**：只剥离逐跳头（含 `Connection` 点名的头），保留
  `Content-Encoding`、`Content-Length`、`Content-Range`、`ETag`、
  `Last-Modified`、`Accept-Ranges` 等；`204/304` 才去掉 `Content-Length`。
- **请求头透传**：`Range`、`If-Range`、`If-None-Match`、`Accept-Encoding`
  以及其它端到端头原样转发；客户端未声明 `Accept-Encoding` 时显式用
  `identity`，避免 httpx 默认的 `gzip,deflate` 让上游返回客户端没要求的表示。
- **续传不安全时退化为整包**：若上游对带条件的 `Range` 返回 `206`，但其
  `ETag` / `Last-Modified` 与客户端 `If-Range` 不一致（或缺失、或弱标签），
  网关丢弃该片段并去掉 `Range`/`If-Range` 重新取整包返回 `200`；若重取仍是
  `206`，则返回 `502 upstream_inconsistent_partial`，绝不把不同版本/编码的
  片段交给客户端拼接。
- **在途计数覆盖整条流**：`pick_node` 时 `inflight += 1`；只有最终空 body
  成功送出才记 `success`。客户端取消/任务取消记 `aborted`（不降级上游），
  上游读流异常记 `error` 并立即降级节点。三条路径都在 `finally` 中
  `aclose()` 上游响应并只归还一次计数，且用 `CancelScope(shield=True)`
  保证收尾不被取消打断——排空等待者不会遗留在途数。
- **排空语义**：置位后新请求立即绕过该节点；已在途请求（含正在下载的流）
  不被取消，继续完整透传；只有 `inflight` 归零才返回 `drained=true`，
  超时返回 `202 drained=false` 并保持排空。
- **两个独立标志位**：`healthy` 只由探测（含请求失败降级）写入；`draining`
  只由人工 drain/resume 写入。**探测成功永不解除排空**，两者交错互不串改。
- **恢复不绕过故障探测**：`resume` 先清排空并保守置 `healthy=false`，再做一次
  真实探测；探测通过前该节点不会被轮询选中。
- **轮询 + 原子登记**：在同一把 `asyncio.Condition` 锁内完成选节点与
  `inflight += 1`，保证「选中即可接流、计数即生效」。
- **不虚报成功**：5xx 如实透传并即时降级；超时返回 504、连接错误返回 502，
  均标记失败并刷新健康状态；上游中途断开时客户端收到的是不完整正文
  （`Content-Length` 不符/连接中断），绝非虚假的完整 200。
- **无节点可接流**：所有节点都不健康或排空中时，`GET /proxy/*` 返回 503。
- **路径保真**：优先用 ASGI `raw_path` 拼上游 URL，百分号编码不被二次编码；
  查询串按原样透传（含重复参数与已编码字符）。

## 自测

```bash
# 无需 docker；需本地具备 fastapi/uvicorn/httpx（可 pip install --target /tmp/pylibs）
PYLIBS=/tmp/pylibs python3 tests/self_test.py
```

覆盖 24 组场景、100 项断言：

1. 轮询 / 状态 / 排空基础语义；2. 在途慢请求排空；3. 503/504/502、超时与
5xx 不虚报、在途计数准确；4. 两个关键交错（探测成功不解除排空、恢复不绕过
故障探测）；5. 多并发在途排空；6. 大文件 identity/gzip 的 200/206 头部与
正文一致；7. If-Range 续传可逐字节拼回整包、过期校验器退整包；8. 请求头
透传；9. 节点切换遇不同版本时不拼接旧片段（含上游违规返回错版本 206 时
网关改取整包）；10. 边收边发；11. 在途下载期间排空；12. 客户端取消；
13. 上游下载中断；14. 查询串/百分号路径/416/HEAD。
