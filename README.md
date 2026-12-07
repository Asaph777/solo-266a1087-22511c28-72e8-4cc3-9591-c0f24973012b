# 地图瓦片重试故障演练台（tile-retry-drill）

地图瓦片查得慢时，**查询服务**与**对象存储**可能各自重试。本项目用 FastAPI
搭一个本地故障演练平台：值班员可以把一批瓦片并发打进来，自由设置

- **两层超时**：查询服务层单次尝试超时 `query_timeout_ms`、对象存储层单次读取超时 `storage_timeout_ms`；
- **单笔总时限**：每笔瓦片请求的硬截止 `deadline_ms`；
- **一份共享重试额度**：`retry_quota`，两层从第 2 次发出起都扣同一份；
- **存储并发上限**：`storage_concurrency`，名额暂满时可 `congest` 立即报拥塞，或 `wait` 在时限内排队；
- **两层故障注入**：慢响应（`delay_ms`）、临时出错（`fail_times` / `sequence`）、永久错误、超时。

每笔返回**成败、原因码、两层实发次数、额度扣减、完整事件时间线**，并附带可直接调用的演练样例与 44 个自动化测试。

---

## 1. 架构

```
值班员 / examples/drill_demo.py / curl / 浏览器控制台
        │  POST /api/drill/batch（一批瓦片 + 全部演练参数）
        ▼
┌──────────────────────────────────────────────────────────────┐
│ tile-drill（FastAPI，app/drill）                              │
│                                                              │
│  BatchRunner：批次并发门 concurrency                           │
│    └─ 每笔 TileRun 状态机（app/drill/engine.py）              │
│         ① 查询服务层 QueryLayerSim（第 1 层，可注入故障）      │
│         ② 对象存储层 StorageDriver（第 2 层，每笔必读）       │
│              ├─ 默认：进程内 StorageLayerSim                   │
│              └─ compose：HttpStorageBackend ──HTTP──▶         │
│  共享额度账本 / 单笔截止时间 / SlotPool 存储名额池 / Metrics   │
└──────────────────────────────────────────────────────────────┘
                          │（compose 拓扑）
                          ▼
┌──────────────────────────────────────────────────────────────┐
│ storage-sim（FastAPI，app/storage_service）                   │
│  GET /tiles/{z}/{x}/{y}  确定性瓦片对象                        │
│  X-Fault-Script 头透传故障脚本；服务端并发信号量 + 指标        │
└──────────────────────────────────────────────────────────────┘
```

- 默认 `docker compose up` 启动**两个**服务：`tile-drill`（:8000）与
  `storage-sim`（宿主 :8020 / 容器 :8001），演练引擎通过 HTTP 调用存储服务，
  与真实的“查询服务 → 对象存储”拓扑一致。
- 不使用 Docker 时也可以单进程运行（存储层为进程内模拟器，引擎语义完全相同，
  测试与控制台默认走这条路径）。

---

## 2. 快速开始（Docker Compose）

```bash
# 构建并启动（tile-drill :8000，storage-sim :8020）
docker compose up --build

# 健康检查
curl -s http://127.0.0.1:8000/healthz
# {"status":"ok","service":"tile-drill",...,"storage_backend":"http"}
```

打开：

- 值班控制台：<http://127.0.0.1:8000/> （或 `/console`）——选预设、改参数、看每笔时间线；
- Swagger 文档：<http://127.0.0.1:8000/docs>；
- 累计观测：<http://127.0.0.1:8000/api/drill/metrics>；
- 存储服务直连指标：<http://127.0.0.1:8020/control/metrics>。

在 Compose 网络内直接跑自带的 9 个演练场景（带自动判定，全部 PASS 才退出 0）：

```bash
docker compose --profile demo up --build demo-runner
```

停止并清理：

```bash
docker compose down
```

> 本仓库交付时所在的构建沙箱没有 Docker 守护进程，因此 Compose 未在该沙箱内
> 实际执行；已用 PyYAML 校验 `docker-compose.yml`，并用两个真实 uvicorn 进程
> 按 compose 的同款接线（`STORAGE_BACKEND=http`）跑通全部样例，见
> [`docs/DELIVERY.md`](docs/DELIVERY.md) 与 `docs/selftest-live.log`。

---

## 3. 本地直接运行（无需 Docker）

```bash
python3 -m pip install -r requirements.txt
python3 -m uvicorn app.drill.main:app --host 127.0.0.1 --port 8000
# 另开终端：
python3 examples/drill_demo.py --base-url http://127.0.0.1:8000
```

若要在本地复现 Compose 的双进程 HTTP 拓扑：

```bash
# 终端 1：对象存储模拟服务（:8011）
python3 -m uvicorn app.storage_service.main:app --port 8011
# 终端 2：演练服务并指向它（:8010）
STORAGE_BACKEND=http STORAGE_URL=http://127.0.0.1:8011 \
  python3 -m uvicorn app.drill.main:app --port 8010
python3 examples/drill_demo.py --base-url http://127.0.0.1:8010
```

一键自检（pytest + 两种真实进程拓扑的样例冒烟）：

```bash
bash scripts/run_selftest.sh          # 44 个 pytest 用例
bash scripts/live_smoke.sh            # 起 3 个本地 uvicorn，跑两遍 9 场景 demo
```

---

## 4. 演练 API

### `POST /api/drill/batch`

请求体（所有参数都有默认值，最小只需 `{"tiles": ["10/843/408"]}`）：

| 字段 | 类型 | 默认 | 说明 |
|---|---|---|---|
| `tiles` | array | 必填，1–512 | 瓦片引用：`"z/x/y"` 字符串、普通 key 字符串，或 `{"id","z","x","y","key"}` 对象 |
| `concurrency` | int 1–256 | `16` | 批次内瓦片的并发度（值班员并发规模） |
| `query_timeout_ms` | float ≥1 | `1500` | **第 1 层**（查询服务）单次尝试超时 |
| `storage_timeout_ms` | float ≥1 | `1200` | **第 2 层**（对象存储）单次读取超时 |
| `deadline_ms` | float ≥1 | `8000` | **单笔总时限**，从该笔开始计时；每次发新调用前检查 |
| `retry_quota` | int 0–100 | `3` | **两层共享的重试额度**（规则见下） |
| `storage_concurrency` | int 1–256 | `4` | **存储并发上限**：本批次存储名额池大小 |
| `slot_full_policy` | `wait`/`congest` | `wait` | 名额暂满时：排队等待 / 立即报拥塞 |
| `slot_wait_ms` | float ≥0 | `2000` | `wait` 策略下等名额的最长时间（同时受剩余总时限约束） |
| `query_fault` | FaultScript | 无故障 | 查询层全局故障脚本 |
| `storage_fault` | FaultScript | 无故障 | 存储层全局故障脚本 |
| `tile_faults` | object | `{}` | 按瓦片 `id`（或 `z/x/y`）覆盖单层脚本，如 `{"late-storage":{"storage":{...}}}` |
| `seed` | int | 随机 | 抖动随机种子（便于复现） |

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
  `min(层超时, 剩余总时限)`。定稿后任何路径（包括迟到回调）都不能再发调用。
- 层超时通过“竞争”实现：超时只让调用方判定本次尝试失败，**不会取消**底层调用任务；
  底层继续跑完其模拟延迟。
- 存储名额在调用**真正结束**时才归还：超时路径把 `SlotToken.release()` 挂在
  尝试任务的 `done_callback` 上；正常在超时内完成的路径则在调用结束后立即归还
  （release 幂等）。
- 迟到应答只写入 `/api/drill/metrics` 的 `late_*` 计数与事件流，**不会改写**
  已返回的那笔结果（批次历史 `GET /api/drill/batches/{id}` 永远是定稿快照）。

### 响应（`BatchResponseOut` 摘要）

```json
{
  "batch_id": "9f3c…", "elapsed_ms": 453.2,
  "total": 3, "ok": 3, "failed": 0,
  "storage_concurrency": 1, "pool_peak_in_use": 1,
  "pool_in_use_at_return": 0,
  "results": [
    {
      "tile_id": "queue-2",
      "tile": {"z": null, "x": null, "y": null, "key": "queue/2"},
      "status": "ok",                 // ok | failed
      "reason": null,                // 见原因码表
      "failed_layer": null,          // query | storage
      "message": "瓦片 queue/2 查询成功",
      "query_attempts": 1,           // 第 1 层实发次数
      "storage_attempts": 1,         // 第 2 层实发次数
      "quota_limit": 0, "quota_charged": 0, "quota_remaining": 0,
      "retry_blocked_reason": null,
      "elapsed_ms": 302.1, "deadline_ms": 8000,
      "late_responses": 0,
      "tile_data": {"key": "queue/2", "etag": "…", "bytes": 3211, …},
      "events": [ {"t_ms": 0.4, "phase": "query", "kind": "dispatch",
                   "attempt": 1, "charged": 0, "detail": "…"}, … ]
    }
  ]
}
```

原因码：`query_timeout`、`query_transient_error`、`query_permanent_error`、
`storage_timeout`、`storage_transient_error`、`storage_permanent_error`、
`retry_quota_exhausted`、`deadline_exceeded`、`storage_congested`、
`storage_slot_wait_timeout`、`internal_error`（完整目录见 `GET /api/meta`）。

其他端点：`GET /healthz`、`GET /api/meta`、`GET /api/drill/history`、
`GET /api/drill/batches/{batch_id}`、`GET /api/drill/metrics`、`GET /console`。

### 故障脚本 `FaultScript`

```json
{
  "delay_ms": 300,            // 每次尝试的基础延迟（ms）；大于层超时即触发“慢响应超时”
  "jitter_ms": 20,            // 额外均匀抖动
  "fail_times": 1,             // 前 N 次尝试失败
  "fail_kind": "transient",   // transient | permanent | timeout
  "fail_delay_ms": 5,          // 失败尝试自己的延迟（缺省用 delay_ms）
  "error_status": 503,
  "error_message": "injected",
  "sequence": [                // 显式逐次脚本，优先级高于 fail_times
    {"outcome": "timeout", "delay_ms": 600},
    {"outcome": "ok", "delay_ms": 10}
  ]
}
```

在 Compose HTTP 拓扑中，引擎把该脚本 base64 编码后通过 `X-Fault-Script` 头、
把尝试序号通过 `X-Attempt-Index` 传给 `storage-sim`，两层对故障的解释完全一致。

---

## 5. 可调用的演练样例

| 样例 | 用法 | 说明 |
|---|---|---|
| 浏览器控制台 | <http://127.0.0.1:8000/> | 8 个一键预设 + 全参数表单 + 结果表 + 逐笔时间线 + 实时指标 |
| Python 零依赖运行器 | `python3 examples/drill_demo.py` | 依次跑 `examples/scenarios.json` 的 9 个场景，打印每笔表格并执行内嵌断言，失败退出码非 0；支持 `--scenario 关键字`、`--base-url`、`--list` |
| curl 脚本 | `BASE_URL=http://127.0.0.1:8000 bash examples/curl_examples.sh` | 6 组可直接复制的 curl（健康、共享额度×2、迟到应答、拥塞、时限截断、历史/元数据） |
| Compose 内置 runner | `docker compose --profile demo up --build demo-runner` | 在 compose 网络内对 `tile-drill:8000` 跑同一套场景断言 |

9 个场景覆盖：健康基线、存储前两次临时错误后恢复、**共享额度=2 两层各重试 1 次成功**、
**共享额度=1 查询先扣光导致存储无法重试**、**600ms 慢存储 vs 120ms 超时的迟到应答**、
cap=1+congest 四并发报拥塞、cap=1+wait 排队串行、总时限截断且存储零发出、永久 404 不重试。

只跑共享额度场景：

```bash
python3 examples/drill_demo.py --scenario shared-quota
```

---

## 6. 自动化自测

```bash
bash scripts/run_selftest.sh
```

`tests/` 共 44 个用例（标准库 `asyncio.run` 驱动，无需 pytest-asyncio）：

- `test_shared_quota.py`：共享额度拆分/饿死/零额度/被查询重试占满 + 40 组随机配置记账不变量；
- `test_late_response.py`：慢调用超时后名额仍占用、真实结束才归还、迟到成功/错误都不改定稿、
  等待中的第二笔在释放后才能拿到名额、查询层迟到计数；
- `test_slot_capacity.py`：congest 即时拒绝且不发调用、wait 串行、等待超时、cap=2 峰值、指标归零；
- `test_deadline_guards.py`：总时限截断后零新调用、存储阶段前截止、永久错误不触发下游、定稿唯一；
- `test_api.py`：TestClient 全接口、422 校验、历史检索、**经 HTTP API 轮询验证迟到计数与名额归零**、控制台；
- `test_storage_http_backend.py`：用 `httpx.ASGITransport` 直连 storage-sim 应用，验证真实 HTTP 驱动的
  重试/共享额度/迟到名额释放，以及存储服务故障头与指标；
- `test_example_scenarios.py`：把 `examples/scenarios.json` 每个场景用其内嵌检查器对真实应用跑一遍；
- `test_faults.py`：故障脚本解析优先级与容错。

最近一次实测结果（2026-12-07，Python 3.11.2 / FastAPI 0.165.2）：

- `pytest`：**44 passed**（日志：[`docs/selftest-pytest.log`](docs/selftest-pytest.log)）；
- `scripts/live_smoke.sh`：单进程拓扑与双进程 HTTP 拓扑各 **28/28 检查 PASS，0 FAIL**
  （日志：[`docs/selftest-live.log`](docs/selftest-live.log)）；
- `examples/curl_examples.sh` 对真实 uvicorn 执行退出码 0
  （日志：[`docs/selftest-curl.log`](docs/selftest-curl.log)）。

---

## 7. 目录结构

```
app/
  common/faults.py          # 两层共用的故障脚本模型与逐次解析
  common/errors.py          # 层异常（超时/临时/永久）
  drill/
    engine.py               # 批次/单笔状态机、共享额度、截止闸门、迟到处理
    slots.py                # 存储并发名额池（实际结束才归还）
    metrics.py              # 进程级计数与迟到事件
    layers.py               # QueryLayerSim / StorageLayerSim / HttpStorageBackend / TileJob
    schemas.py              # Pydantic 请求/响应模型
    main.py                 # FastAPI 路由、历史、指标、控制台
    static/index.html       # 零依赖值班控制台
  storage_service/main.py   # 独立对象存储模拟 FastAPI 服务
examples/
  scenarios.json            # 9 个带自动判定的演练场景
  drill_demo.py             # 零依赖可调用运行器（兼作端到端自检）
  curl_examples.sh          # curl 样例
tests/                      # 44 个 pytest 用例
scripts/
  run_selftest.sh           # pytest 入口
  live_smoke.sh             # 双拓扑真实进程冒烟
Dockerfile                  # 两个服务共用镜像（默认 CMD 为 drill）
docker-compose.yml         # storage-sim + tile-drill + 可选 demo-runner(profile)
requirements.txt
docs/DELIVERY.md            # 交付核对：已实现 / 实测 / 未完成
```

---

## 8. 已知边界与未完成事项

详见 [`docs/DELIVERY.md`](docs/DELIVERY.md)。要点：

- 沙箱内无 Docker 二进制/守护进程，`docker compose up --build` 未在本机实际执行；
  Compose 文件已通过 YAML 解析，且其中的服务接线（uvicorn 模块、环境变量、HTTP 后端、
  健康检查逻辑）已用等价的本地双进程方式实测。
- 演练对象是**故障与重试行为的模拟器**：瓦片内容是确定性的元数据/校验和，不是真实 PNG 瓦片；
  没有接入真实 S3/MinIO、真实地图瓦片服务或鉴权链路。
- 批次结果保存在进程内存（最近 50 批），未做持久化与多副本共享；`storage_concurrency`
  名额池是**每批次**一个（符合“一批演练设置一个上限”的语义），进程指标为跨批次聚合计数。
- 未做压测/性能基准与鉴权；接口绑定容器内 `0.0.0.0`，仅供本地演练，勿直接暴露公网。
