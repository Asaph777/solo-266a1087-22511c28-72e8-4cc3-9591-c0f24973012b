# 地图瓦片重试故障演练台（tile-retry-drill）

地图瓦片查得慢时，**查询服务**与**对象存储**可能各自重试。本项目用 FastAPI
搭一个本地故障演练平台：值班员可以把一批瓦片并发打进来，自由设置

- **两层超时**：查询服务层单次尝试超时 `query_timeout_ms`、对象存储层单次读取超时 `storage_timeout_ms`；
- **单笔总时限**：每笔瓦片请求的硬截止 `deadline_ms`；
- **一份共享重试额度**：`retry_quota`，两层从第 2 次发出起都扣同一份；
- **存储并发上限**：`storage_concurrency`，名额暂满时可 `congest` 立即报拥塞，或 `wait` 在时限内排队；
- **两层故障注入**：慢响应（`delay_ms` + 确定性 `jitter_ms`）、临时出错（`fail_times` / `sequence`）、永久错误、超时；
- **可复演种子**：`seed` 让每次尝试采用的脚本延时成为
  `(批次 seed, 瓦片在批内位置, 层, 尝试序号)` 的纯函数，并发先后改变也不影响对照。

每笔返回**成败、原因码、两层实发次数、额度扣减、完整事件时间线**（每个 dispatch
事件带解析后的 `delay_ms` / `outcome`），存储服务记录每一次实际执行的尝试及其
**采用的脚本延时**（`GET /control/attempts`），并附带可直接调用的演练样例、
两种后端对照脚本与 **60 个自动化测试**。

> 本轮修复重点：从进程内存储切到 HTTP 存储后，固定 seed 曾无法复现注入延时、
> 脚本永久故障借默认 503 返回会被误判为临时错误而触发重试。修复与实测见
> [`docs/DELIVERY.md`](docs/DELIVERY.md)。

---

## 1. 架构

```
值班员 / examples/drill_demo.py / examples/compare_backends.py / curl / 浏览器控制台
        │  POST /api/drill/batch（一批瓦片 + 全部演练参数 + seed）
        ▼
┌──────────────────────────────────────────────────────────────┐
│ tile-drill（FastAPI，app/drill）                              │
│                                                              │
│  BatchRunner：批次并发门 concurrency                           │
│    └─ 每笔 TileRun 状态机（app/drill/engine.py）              │
│         ① 查询服务层 QueryLayerSim（第 1 层，可注入故障）      │
│         ② 对象存储层 StorageDriver（第 2 层，每笔必读）       │
│              ├─ 默认：进程内 StorageLayerSim                   │
│              └─ compose：HttpStorageBackend ──HTTP──▶          │
│  坐标确定性 RNG（common/faults.py）/ 共享额度账本 / 单笔截止   │
│  SlotPool 存储名额池 / Metrics                                │
└──────────────────────────────────────────────────────────────┘
                          │（compose 拓扑，HTTP 后端）
                          ▼
┌──────────────────────────────────────────────────────────────┐
│ storage-sim（FastAPI，app/storage_service）                   │
│  GET/POST /tiles/{z}/{x}/{y}  确定性瓦片对象                  │
│  X-Fault-Script 头或 POST body 接收【原格式 FaultScript】     │
│  X-Drill-Seed / X-Tile-Position 坐标确定性抖动                │
│  响应回显 X-Fault-Outcome / fault_outcome（按脚本类型分型）    │
│  GET /control/attempts  执行过的尝试 + 采用的脚本延时         │
│  POST /control/fault/resolve  原格式序列解析预览              │
│  服务端并发信号量 + 指标                                      │
└──────────────────────────────────────────────────────────────┘
```

- 默认 `docker compose up` 启动**三个**服务：`tile-drill`（:8000，HTTP 存储后端）、
  `tile-drill-inproc`（宿主 :8002，进程内存储后端，供对照）与
  `storage-sim`（宿主 :8020 / 容器 :8001）。
- 不使用 Docker 时也可以单进程运行（存储层为进程内模拟器，引擎语义完全相同，
  测试与控制台默认走这条路径）；也可以按 README 第 3 节起两个真实 uvicorn
  进程复现 Compose 的 HTTP 接线。

### 1.1 复演确定性契约（本轮核心约定）

同一批输入与同一个 `seed` 复演时，脚本对某次尝试采用的延时只由以下坐标决定：

```
key = "tile-drill-replay-v1|seed=<seed>|pos=<瓦片在 tiles 数组中的下标>|layer=<query|storage>|attempt=<0-based 尝试序号>"
rng = random.Random(key)
spec = FaultScript.attempt(attempt, rng)
```

- 引擎在每次 dispatch 前用该坐标 RNG 解析 `AttemptSpec`，写入事件的
  `delay_ms` / `outcome`；进程内存储层直接使用同一 RNG。
- HTTP 后端通过 `X-Drill-Seed`、`X-Tile-Position`、`X-Attempt-Index` 把坐标
  传给 `storage-sim`；存储服务用**同一份**
  `app/common/faults.resolve_attempt` 解析并真实 sleep，然后把实际采用的
  `delay_ms`、脚本类型、HTTP 状态写入尝试日志。
- 因此即使并发先后、名额获取顺序、批次并发度（1 vs 16）改变，
  `(瓦片位置, 存储尝试序号)` 对应的延时在两次复演、在两种后端之间都一致。
- 请求未带 `seed` 时，引擎为每批随机生成一个种子并在响应 `config.seed`
  回显，保证任何一批都可事后复演。

### 1.2 故障分型契约（脚本类型优先于 HTTP 状态码）

HTTP 拓扑中，`storage-sim` 的响应始终携带**脚本解析出的类型**
（响应头 `X-Fault-Outcome` 与 JSON 字段 `fault_outcome`）。
`HttpStorageBackend` 据此抛 `LayerPermanentError / LayerTimeoutError /
LayerTransientError`，引擎再决定原因码与是否重试——**不看 HTTP 状态码的通常语义**：

| 脚本 outcome | 脚本 `status`（可任意） | HTTP 实际 | 引擎终态 | 是否重试 |
|---|---|---|---|---|
| `permanent`（`fail_kind=permanent` 默认 `error_status=503`） | 503 | 503 | `storage_permanent_error` | 否（s=1） |
| `permanent` 序列项 | 200 | 200 | `storage_permanent_error` | 否（s=1） |
| `transient` 序列项 | 404 | 404 | `storage_transient_error` | 是，恢复后 `ok`（s=2） |
| `timeout` 序列项（延时很小、按时返回） | 503/504 | 503/504 | `storage_timeout` | 受额度/时限决定 |

只有在缺少脚本类型回显时（如存储自身并发保护返回的
`storage_server_congested` 503、代理层错误）才回退到 HTTP 状态码语义。

---

## 2. 快速开始（Docker Compose）

```bash
# 构建并启动（tile-drill :8000 HTTP 后端；tile-drill-inproc :8002 进程内后端；
#               storage-sim 宿主 :8020 / 容器 :8001）
docker compose up --build

# 健康检查
curl -s http://127.0.0.1:8000/healthz
# {"status":"ok","service":"tile-drill",...,"storage_backend":"http"}
curl -s http://127.0.0.1:8002/healthz   # "storage_backend":"inprocess"
```

打开：

- 值班控制台（HTTP 后端）：<http://127.0.0.1:8000/> （或 `/console`）——预设含
  “固定seed抖动复演”“永久故障伪装成503”，表单新增 seed / 存储 jitter 输入；
- 值班控制台（进程内后端）：<http://127.0.0.1:8002/>；
- Swagger 文档：<http://127.0.0.1:8000/docs>；
- 累计观测：<http://127.0.0.1:8000/api/drill/metrics>；
- 存储服务直连指标：<http://127.0.0.1:8020/control/metrics>；
- **存储执行过的尝试与采用的脚本延时**：<http://127.0.0.1:8020/control/attempts>
  （可按 `seed` / `batch_id` / `tile_position` / `key` / `outcome` 过滤）。

在 Compose 网络内跑自带的 12 个演练场景（带自动判定，全部 PASS 才退出 0）：

```bash
docker compose --profile demo up --build demo-runner
```

跑两种后端的同 seed 复演与故障分型对照（25 项断言）：

```bash
docker compose --profile compare up --build compare-runner
# 等价于在宿主机执行：
python3 examples/compare_backends.py
#   --http-url http://127.0.0.1:8000 \
#   --inproc-url http://127.0.0.1:8002 \
#   --storage-url http://127.0.0.1:8020
```

停止并清理：

```bash
docker compose down
```

> 本仓库交付时所在的构建沙箱没有 Docker 守护进程（无 docker 二进制/无特权），
> 因此 Compose 未在该沙箱内实际执行；`docker-compose.yml` 已通过 YAML 解析，
> 并按 compose 的同款接线用三个真实 uvicorn 进程跑通全部场景与对照脚本，见
> [`docs/DELIVERY.md`](docs/DELIVERY.md) 与 `docs/selftest-live.log`。

---

## 3. 本地直接运行（无需 Docker）

```bash
python3 -m pip install -r requirements.txt
python3 -m uvicorn app.drill.main:app --host 127.0.0.1 --port 8000
# 另开终端：
python3 examples/drill_demo.py --base-url http://127.0.0.1:8000
```

若要在本地复现 Compose 的双进程 HTTP 拓扑并同时对照进程内后端（与
`scripts/live_smoke.sh` 同款）：

```bash
# 终端 1：对象存储模拟服务（:8101）
python3 -m uvicorn app.storage_service.main:app --port 8101
# 终端 2：HTTP 后端演练服务（:8102）
STORAGE_BACKEND=http STORAGE_URL=http://127.0.0.1:8101 \
  python3 -m uvicorn app.drill.main:app --port 8102
# 终端 3：进程内后端演练服务（:8100）
python3 -m uvicorn app.drill.main:app --port 8100
# 对照（自动断言，退出码即结果）
python3 examples/compare_backends.py \
  --http-url http://127.0.0.1:8102 \
  --inproc-url http://127.0.0.1:8100 \
  --storage-url http://127.0.0.1:8101
# curl 版对照示例（含存储直连接口）
HTTP_URL=http://127.0.0.1:8102 INPROC_URL=http://127.0.0.1:8100 \
STORAGE_URL=http://127.0.0.1:8101 bash examples/curl_backend_compare.sh
```

一键自检（pytest + 两种真实进程拓扑的样例冒烟 + 双后端对照）：

```bash
bash scripts/run_selftest.sh          # 60 个 pytest 用例（可用 PYTHON=/path/python 指定解释器）
bash scripts/live_smoke.sh            # 起 3 个本地 uvicorn：两套 12 场景 demo + 25 项对照 + curl 对照
```

---

## 4. 演练 API

### `POST /api/drill/batch`

请求体（所有参数都有默认值，最小只需 `{"tiles": ["10/843/408"]}`）：

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `tiles` | array | 必填，1–512 | 瓦片引用：`"z/x/y"` 字符串、普通 key 字符串，或 `{"id","z","x","y","key"}` 对象；**数组下标即批内位置 `tile_position`** |
| `concurrency` | int 1–256 | `16` | 批次内瓦片的并发度（值班员并发规模） |
| `query_timeout_ms` | float ≥1 | `1500` | **第 1 层**（查询服务）单次尝试超时 |
| `storage_timeout_ms` | float ≥1 | `1200` | **第 2 层**（对象存储）单次读取超时 |
| `deadline_ms` | float ≥1 | `8000` | **单笔总时限**，从该笔开始计时；每次发新调用前检查；尝试预算裁剪为 `min(层超时, 剩余总时限)` |
| `retry_quota` | int 0–100 | `3` | **两层共享的重试额度**（规则见下） |
| `storage_concurrency` | int 1–256 | `4` | **存储并发上限**：本批次存储名额池大小 |
| `slot_full_policy` | `wait`/`congest` | `wait` | 名额暂满时：排队等待 / 立即报拥塞 |
| `slot_wait_ms` | float ≥0 | `2000` | `wait` 策略下等名额的最长时间（同时受剩余总时限约束） |
| `query_fault` | FaultScript | 无故障 | 查询层全局故障脚本（原格式） |
| `storage_fault` | FaultScript | 无故障 | 存储层全局故障脚本（原格式） |
| `tile_faults` | object | `{}` | 按瓦片 `id`（或 `z/x/y`）覆盖单层脚本，如 `{"late-storage":{"storage":{...}}}` |
| `seed` | int | 随机生成并回显 | 复演种子；与瓦片位置/层/尝试序号共同决定抖动 |

### 共享额度的精确记账规则（本演练的核心约定）

1. 每笔请求只有**一份** `retry_quota` 令牌池，查询层与存储层共用。
2. 每一层的**第一次发出**是基线尝试，**不扣额度**。
3. 任一层从**第 2 次发出起**（即该层的重试），在**发出之前**检查并扣减 1 个令牌；
   额度为 0 时不再发出该次调用。
4. 因此一笔的记账恒等式为：
   `quota_charged = max(0, query_attempts-1) + max(0, storage_attempts-1)`，
   且 `quota_charged ≤ retry_quota`（测试中对 40 组随机配置做了不变量校验）。
5. 终态原因策略：
   - 因永久错误 / 名额 / 总时限停止时，`reason` 取对应硬原因
     （`query_permanent_error`、`storage_permanent_error`、`storage_congested`、
     `storage_slot_wait_timeout`、`deadline_exceeded`）；
   - 重试被额度拦截且**此前已有令牌被消费**时，`reason = retry_quota_exhausted`；
   - 若配置的 `retry_quota=0`（从未扣过令牌），`reason` 保留最后一次真实层错误
     （如 `storage_timeout`），并用 `retry_blocked_reason="retry_quota_exhausted"`
     与时间线中的 `quota/retry_denied` 事件标注“为何没有重试”。

### 不变量：时限、上游结束、名额与迟到应答

- 每次发新调用前都过 `deadline` 与 `finalized` 闸门；单次尝试的超时预算取
  `min(层超时, 剩余总时限)`。**是否超时由演练时限竞速裁定**；定稿后任何路径
  （包括迟到回调）都不能再发调用。
- 层超时通过“竞争”实现：超时只让调用方判定本次尝试失败，**不会取消**底层调用任务；
  底层继续跑完其模拟延迟（HTTP 客户端 `timeout=None`，同样不取消在途请求）。
- 存储名额在调用**真正结束**时才归还：超时路径把 `SlotToken.release()` 挂在
  尝试任务的 `done_callback` 上；正常在超时内完成的路径则在调用结束后立即归还
  （release 幂等）。
- 迟到应答只写入 `/api/drill/metrics` 的 `late_*` 计数与事件流、以及存储服务
  尝试日志，**不会改写**已返回的那笔结果（批次历史
  `GET /api/drill/batches/{id}` 永远是定稿快照）。

### 响应（`BatchResponseOut` 摘要）

```json
{
  "batch_id": "9f3c…", "elapsed_ms": 453.2,
  "total": 3, "ok": 3, "failed": 0,
  "storage_concurrency": 1, "pool_peak_in_use": 1,
  "pool_in_use_at_return": 0,
  "config": {"seed": 20261207, "...": "..."},
  "results": [
    {
      "tile_id": "queue-2",
      "tile": {"z": null, "x": null, "y": null, "key": "queue/2"},
      "status": "ok",                 // ok | failed
      "reason": null,                 // 见原因码表
      "failed_layer": null,           // query | storage
      "message": "瓦片 queue/2 查询成功",
      "query_attempts": 1,
      "storage_attempts": 1,
      "quota_limit": 0, "quota_charged": 0, "quota_remaining": 0,
      "retry_blocked_reason": null,
      "elapsed_ms": 302.1, "deadline_ms": 8000,
      "late_responses": 0,
      "tile_data": {"key": "queue/2", "etag": "…", "bytes": 3211, …,
                    "fault_outcome": "ok", "resolved_delay_ms": 20.0},
      "events": [ {"t_ms": 0.4, "phase": "storage", "kind": "dispatch",
                   "attempt": 1, "charged": 0,
                   "delay_ms": 24.2204, "outcome": "ok",
                   "detail": "…脚本采用延时 24.22ms、类型 ok（坐标 pos=0 attempt=1 seed=20261207）…"} ]
    }
  ]
}
```

原因码：`query_timeout`、`query_transient_error`、`query_permanent_error`、
`storage_timeout`、`storage_transient_error`、`storage_permanent_error`、
`retry_quota_exhausted`、`deadline_exceeded`、`storage_congested`、
`storage_slot_wait_timeout`、`internal_error`（完整目录见 `GET /api/meta`）。

其他演练端点：`GET /healthz`、`GET /api/meta`、`GET /api/drill/history`、
`GET /api/drill/batches/{batch_id}`、`GET /api/drill/metrics`、`GET /console`。

### 故障脚本 `FaultScript`（批次接口与存储直连接口共用同一原格式）

```json
{
  "delay_ms": 300,            // 每次尝试的基础延迟（ms）；大于层超时即触发“慢响应超时”
  "jitter_ms": 20,            // 额外均匀抖动；按 seed+位置+层+序号确定性取值
  "fail_times": 1,             // 前 N 次尝试失败
  "fail_kind": "transient",   // transient | permanent | timeout
  "fail_delay_ms": 5,         // 失败尝试自己的延迟（缺省用 delay_ms 解析值）
  "error_status": 503,        // 脚本故障携带的 HTTP 状态（可与类型语义不一致，分型以 outcome 为准）
  "error_message": "injected",
  "sequence": [                // 显式逐次脚本，优先级高于 fail_times；条目可带 outcome/delay_ms/status/message
    {"outcome": "timeout", "delay_ms": 600},
    {"outcome": "permanent", "status": 503},
    {"outcome": "ok", "delay_ms": 10}
  ]
}
```

在 Compose HTTP 拓扑中，引擎把该脚本 base64 编码后通过 `X-Fault-Script` 头、
把尝试序号通过 `X-Attempt-Index`、把复演坐标通过 `X-Drill-Seed /
X-Tile-Position / X-Batch-Id / X-Tile-Id` 传给 `storage-sim`；
两层对故障的解释、延时解析与分型完全一致。

### 存储服务直连接口（`app/storage_service`，宿主 :8020）

| 端点 | 说明 |
|---|---|
| `GET /healthz` | 存储服务健康与并发上限 |
| `GET /control/metrics` | 请求/成功/错误/在途/峰值/服务端拥塞计数 + `recent_attempts` |
| `GET /control/attempts` | **执行过的尝试日志**：每条含全局 `seq`、`batch_id`、`tile_position`、`seed`、`attempt_index`、`script_outcome`、**`delay_ms`（实际采用的脚本延时）**、`script_status`、`http_status`、`latency_ms`、`resolved_via`；过滤参数 `batch_id/seed/tile_position/key/outcome/limit` |
| `POST /control/fault/resolve` | 请求体即原格式 `FaultScript`（可附 `seed/tile_position/attempt_index`），返回该次尝试解析出的 `outcome/delay_ms/status/message`，不执行延时 |
| `GET /tiles/{key:path}` | 瓦片读取；故障脚本走 `X-Fault-Script`（base64 原格式 JSON）+ `X-Attempt-Index` + 坐标头 |
| `POST /tiles/{key:path}` | 瓦片读取的直连接口：**请求体就是原格式 `FaultScript`**，可额外带 `seed/tile_position/attempt_index/batch_id/tile_id/slot_wait_ms`；响应头回显 `X-Fault-Outcome`、`X-Fault-Delay-Ms` |

直接用 curl 对照存储直连与批次接口的例子见
[`examples/curl_backend_compare.sh`](examples/curl_backend_compare.sh)。

---

## 5. 可调用的演练样例

| 样例 | 用法 | 说明 |
|---|---|---|
| 浏览器控制台 | <http://127.0.0.1:8000/>（:8002 为进程内后端） | 10 个一键预设 + 全参数表单（含 seed/jitter）+ 结果表 + 逐笔时间线 + 实时指标 |
| Python 零依赖运行器 | `python3 examples/drill_demo.py` | 依次跑 `examples/scenarios.json` 的 **12 个场景**，打印每笔表格并执行内嵌断言，失败退出码非 0；支持 `--scenario 关键字`、`--base-url`、`--list` |
| **双后端对照运行器** | `python3 examples/compare_backends.py` | 同一固定 seed/输入分别打 HTTP 与进程内两个 drill，各跑并发 8 与并发 1 两遍复演，按 `(瓦片位置, 存储尝试序号)` 对照延时；与 `/control/attempts` 日志三方核对；并在两后端验证故障分型矩阵；**25 项断言** |
| curl 基础样例 | `BASE_URL=http://127.0.0.1:8000 bash examples/curl_examples.sh` | 6 组可直接复制的 curl（健康、共享额度×2、迟到应答、拥塞、时限截断、历史/元数据） |
| **curl 双后端对照** | `bash examples/curl_backend_compare.sh` | 同时对 :8000/:8002 发同 seed 复演与 503 永久/404 临时分型请求，并直连 :8020 演示 POST 原格式序列与尝试日志查询 |
| Compose 内置 runner | `docker compose --profile demo up --build demo-runner` | 在 compose 网络内对 `tile-drill:8000` 跑同一套 12 场景断言（含两个分型回归场景） |
| Compose 对照 runner | `docker compose --profile compare up --build compare-runner` | 在 compose 网络内跑 `compare_backends.py` 的 25 项对照断言 |

12 个场景覆盖：健康基线、存储前两次临时错误后恢复、**共享额度=2 两层各重试 1 次成功**、
**共享额度=1 查询先扣光导致存储无法重试**、**600ms 慢存储 vs 120ms 超时的迟到应答**、
cap=1+congest 四并发报拥塞、cap=1+wait 排队串行、总时限截断且存储零发出、
永久 404 不重试、**永久脚本借默认 503 返回仍判 permanent 不重试（HTTP 拓扑回归）**、
**临时脚本伪装 404 仍重试并恢复**、**固定 seed + 8 瓦片抖动复演**。

只跑共享额度场景：

```bash
python3 examples/drill_demo.py --scenario shared-quota
```

只跑双后端对照：

```bash
python3 examples/compare_backends.py --http-url http://127.0.0.1:8000 \
  --inproc-url http://127.0.0.1:8002 --storage-url http://127.0.0.1:8020
```

---

## 6. 自动化自测

```bash
bash scripts/run_selftest.sh          # 60 个 pytest 用例（标准库 asyncio.run 驱动，无需 pytest-asyncio）
bash scripts/live_smoke.sh            # 起 3 个本地 uvicorn：两套 12 场景 demo（各 35 检查）+ 25 项对照 + curl 对照
```

`tests/` 共 **60 个用例**：

- `test_shared_quota.py`：共享额度拆分/饿死/零额度/被查询重试占满 + 40 组随机配置记账不变量；
- `test_late_response.py`：慢调用超时后名额仍占用、真实结束才归还、迟到成功/错误都不改定稿、
  等待中的第二笔在释放后才能拿到名额、查询层迟到计数；
- `test_slot_capacity.py`：congest 即时拒绝且不发调用、wait 串行、等待超时、cap=2 峰值、指标归零；
- `test_deadline_guards.py`：总时限截断后零新调用、存储阶段前截止、永久错误不触发下游、定稿唯一；
- `test_api.py`：TestClient 全接口、422 校验、历史检索、**经 HTTP API 轮询验证迟到计数与名额归零**、控制台；
- `test_storage_http_backend.py`：用 `httpx.ASGITransport` 直连 storage-sim 应用，验证真实 HTTP 驱动的
  重试/共享额度/迟到名额释放，以及存储服务故障头与指标；
- `test_example_scenarios.py`：把 `examples/scenarios.json` 的 12 个场景用其内嵌检查器对真实应用跑一遍；
- `test_faults.py`：故障脚本解析优先级与容错（含原格式 `sequence` 透传）；
- **`test_seed_replay.py`（新增）**：坐标 RNG 纯函数性、进程内两种并发度下同坐标延时一致、
  HTTP 两遍复演与 `/control/attempts` 日志按 `(seed, 位置, 尝试)` 三方核对精确相等、
  存储头/POST 两种直连接口接收原格式序列并记录采用延时；
- **`test_fault_typing.py`（新增）**：HTTP 下 permanent+503、permanent+200 立即终态不重试，
  transient+404 重试恢复，按时返回的 scripted timeout 按 `storage_timeout` 分型，
  查询层 permanent+503 不触发存储，HTTP 总时限裁剪预算与孤儿名额释放。

最近一次实测结果（2026-12-07，Python 3.11.2 / FastAPI 0.165.2 / Pydantic 2.14.4 /
httpx 0.29.0 / pytest 9.2.0；依赖版本与 `requirements.txt` 一致）：

- `pytest`：**60 passed**（日志：[`docs/selftest-pytest.log`](docs/selftest-pytest.log)）；
- `scripts/live_smoke.sh`：进程内拓扑与双进程 HTTP 拓扑的 12 场景各 **35/35 检查 PASS**，
  `compare_backends.py` **25/25 断言 PASS**（含两后端坐标延时逐位相同，
  如 seed=20261207 的 pos0=63.2169ms 在 HTTP 与进程内完全一致），
  curl 对照脚本退出码 0（日志：[`docs/selftest-live.log`](docs/selftest-live.log)、
  `/tmp/drill-smoke-final/curl-backend-compare.log`）；
- `examples/curl_examples.sh` 对真实 uvicorn 执行退出码 0
  （日志：[`docs/selftest-curl.log`](docs/selftest-curl.log)）；
- 控制台内嵌 JS 通过 `node --check`；`docker-compose.yml` / `scenarios.json` 通过 YAML/JSON 解析。

---

## 7. 目录结构

```
app/
  common/faults.py          # 两层共用的故障脚本模型、逐次解析、坐标确定性 RNG
  common/errors.py          # 层异常（超时/临时/永久）
  drill/
    engine.py               # 批次/单笔状态机、坐标解析、共享额度、截止闸门、迟到处理
    slots.py                # 存储并发名额池（实际结束才归还）
    metrics.py              # 进程级计数与迟到事件
    layers.py               # QueryLayerSim / StorageLayerSim / HttpStorageBackend / TileJob / AttemptCorrelation
    schemas.py              # Pydantic 请求/响应模型（事件含 delay_ms/outcome）
    main.py                 # FastAPI 路由、历史、指标、控制台、后端选择
    static/index.html       # 零依赖值班控制台（seed/jitter 控件 + 新预设）
  storage_service/main.py   # 独立对象存储模拟 FastAPI 服务（尝试日志/直连 POST/解析预览）
examples/
  scenarios.json            # 12 个带自动判定的演练场景
  drill_demo.py             # 零依赖可调用运行器（兼作端到端自检）
  compare_backends.py       # 【新】两种后端同 seed 复演 + 故障分型对照（25 断言）
  curl_examples.sh          # 6 组 curl 样例
  curl_backend_compare.sh   # 【新】两后端 + 存储直连的 curl 对照样例
tests/                      # 60 个 pytest 用例（含 test_seed_replay / test_fault_typing）
scripts/
  run_selftest.sh           # pytest 入口（PYTHON 可覆盖解释器）
  live_smoke.sh             # 三进程真实冒烟：两套场景 + 对照 + curl 对照
Dockerfile                  # 两个（三个）服务共用镜像（默认 CMD 为 drill）
docker-compose.yml          # storage-sim + tile-drill + tile-drill-inproc + demo/compare profiles
requirements.txt
docs/DELIVERY.md            # 交付核对：本轮修复内容 / 实测 / 未完成项
```

---

## 8. 已知边界与未完成事项

详见 [`docs/DELIVERY.md`](docs/DELIVERY.md)。要点：

- 交付沙箱内**没有 Docker 二进制/守护进程且无特权**，`docker compose up --build`
  未在本机实际执行；Compose 文件已通过 YAML 解析，服务接线（uvicorn 模块、环境变量、
  HTTP 后端、健康检查、profile 命令、端口）已用等价的三个本地 uvicorn 进程实测
  （`scripts/live_smoke.sh` 全绿）。在有 Docker 的机器上
  `docker compose up --build` 与两个 profile runner 应可直接运行。
- 演练对象是**故障与重试行为的模拟器**：瓦片内容是确定性的元数据/校验和，不是真实 PNG 瓦片；
  没有接入真实 S3/MinIO、真实地图瓦片服务或鉴权链路。
- 批次结果保存在进程内存（最近 50 批），未做持久化与多副本共享；`storage_concurrency`
  名额池是**每批次**一个；存储尝试日志为每个 storage-sim 进程的内存 deque
  （默认保留最近 2000 条，`STORAGE_ATTEMPT_LOG_MAXLEN` 可调），进程重启即清空。
- 未做压测/性能基准与鉴权；接口绑定容器内 `0.0.0.0`，仅供本地演练，勿直接暴露公网。
