# 交付核对报告（DELIVERY）

- 任务：FastAPI 本地地图瓦片查询故障演练（两层超时 / 单笔总时限 / 共享重试额度 /
  存储并发上限 / 两层故障注入 / 并发批次 / 拥挤与等待 / 迟到应答 / Compose 与样例）
- 交付日期：2026-12-07
- 运行环境实测：Linux x86_64，Python 3.11.2，FastAPI 0.165.2，Pydantic 2.14.4，
  Uvicorn 0.56.0，httpx 0.29.0，pytest 9.2.0；Node 仅用于校验控制台 JS 语法。
- 结论：**需求项全部落地并有自动化/真实进程实测；44 个 pytest 全过；
  两套真实进程拓扑各 28 项样例断言全过；curl 样例退出码 0。**
  唯一未在本沙箱执行的是 `docker compose` 本身（环境无 Docker 二进制/守护进程），
  已用等价的 uvicorn 双进程接线替代实测，详见“未完成/限制”。

---

## 1. 已实现事项（对照需求逐条）

| 需求原文要点 | 实现位置 | 验证方式 |
|---|---|---|
| 用 FastAPI 做本地故障演练 | `app/drill/main.py`（演练 API + 控制台）、`app/storage_service/main.py`（存储模拟服务） | pytest + 真实 uvicorn |
| 值班员并发查一批瓦片 | `POST /api/drill/batch`，`concurrency` 批次并发门 + `asyncio.gather`；控制台表格 | `test_api.py`、demo 9 场景 |
| 设置两层超时 | `query_timeout_ms`（查询层）、`storage_timeout_ms`（存储层），每次尝试独立竞速 | 迟到/时限测试与场景 |
| 单笔总时限 | `deadline_ms` 单调截止；每次发调用前检查，尝试预算裁剪到剩余时间 | `test_deadline_guards.py` |
| 重试额度（共享一份） | 每笔一个 `quota_left`；两层各自首次免费，第 2 次起发出前扣同一池 1 令牌 | `test_shared_quota.py`（含 40 组随机不变量） |
| 存储并发上限 | 每批次 `SlotPool(storage_concurrency)` 信号量名额池，跨瓦片共享 | `test_slot_capacity.py` |
| 两层都能模拟慢响应 | `FaultScript.delay_ms/jitter_ms`，延迟大于层超时即触发调用方超时 | late 场景（600ms vs 120ms） |
| 两层都能模拟临时出错 | `fail_times/fail_kind` 与 `sequence`（transient/permanent/timeout、状态码） | 多个场景 + `test_faults.py` |
| 每次查瓦片都要读存储 | 状态机在查询层成功后必进存储阶段；成功结果带存储层 `tile_data`（etag/sha256/bytes） | 全部成功用例断言 `layer=object-storage` |
| 任一层第 2 次发出扣同一份额度 | 记账恒等式 `charged=max(0,q-1)+max(0,s-1)`，随机测试校验 | 同上 |
| 上游尝试已结束/时限到就不再发新下游调用 | 顺序阶段机 + `finalized` 闸门 + 循环顶守卫；回调只记录不派发 | 时限截断 q=5/s=0；永久查询错误 s=0 |
| 存储调用实际结束才归还名额 | 超时不取消底层任务；`SlotToken.release()` 挂在任务 `done_callback`；正常路径结束即释（幂等） | `test_late_response.py` 同事件循环内轮询 `pool.in_use` |
| 迟到应答不改已定结果 | 超时即定稿；迟到结果只进 `metrics.late_events`；批次历史为冻结快照 | API 测试轮询 metrics 后再取 batch 比对 |
| 名额暂满可报拥塞 | `slot_full_policy="congest"`：立即 `storage_congested`，不发调用、不计尝试/额度 | cap=1 四并发：1 成 3 拥塞 |
| 名额暂满可在时限内等 | `slot_full_policy="wait"` + `slot_wait_ms`（受总时限约束），超时 `storage_slot_wait_timeout` | 串行队列（151/302/453ms）与 80ms 等待超时测试 |
| 返回每笔成败、原因、两层实发次数 | `TileResultOut`：`status/reason/query_attempts/storage_attempts/quota_charged/…/events` | 所有 API/场景断言 |
| 供值班员调整参数 | `/console` 单页控制台（预设/表单/时间线/指标）、`/api/meta` 原因目录、history、metrics | `test_console_page_served` + 手工语法校验 |
| Docker Compose 启动 | `Dockerfile`（两服务共用镜像）、`docker-compose.yml`（storage-sim + tile-drill + profile demo-runner、健康检查、依赖条件） | YAML 解析通过；接线用真实进程实测 |
| 附可调用演练样例 | `examples/scenarios.json`（9 场景带检查）、`examples/drill_demo.py`（零依赖）、`examples/curl_examples.sh` | 两种拓扑各 28 项检查全过；curl 退出 0 |
| 交付前核对改动 | 见本文件与 `git status`；测试日志留存 `docs/selftest-*.log` | 本报告 |

### 关键语义的一个设计说明

终态 `reason` 的选择：硬停止（永久错误 / 名额失败 / 总时限）直接用对应原因码；
当重试被额度拦截且**此前已有重试消费过令牌**时为 `retry_quota_exhausted`
（如“查询重试先扣光 1 额度，存储首次失败后无法重试”）；若 `retry_quota=0`
（从未消费），主原因保留最后一次真实层错误（如 `storage_timeout`），
并通过 `retry_blocked_reason` 字段与时间线 `quota/retry_denied` 事件标明额度拦截。
这样值班员既能看到“存储超时”这个直接故障，也能看到“为什么没有重试”。

---

## 2. 实测记录（可复现命令与结果）

### 2.1 自动化测试

命令：

```bash
python3 -m pytest tests -v
# 或 bash scripts/run_selftest.sh
```

结果：**44 passed, 1 warning in 8.26s**（warning 仅为 Starlette TestClient
对 httpx 版本的弃用提示，不影响结果）。完整逐用例日志：
[`selftest-pytest.log`](selftest-pytest.log)。

重点自测（题目点名的两项）：

- **共享额度**：
  - `test_shared_quota_two_each_layer_retries_once_and_succeeds`：quota=2，
    查询、存储各 1 次临时错误 → `q=2 s=2 charged=2` 成功；
  - `test_shared_quota_starved_by_query_retry_blocks_storage_retry`：quota=1，
    查询第 2 次发出扣掉唯一令牌并成功，存储第 1 次失败后第 2 次被拒 →
    `reason=retry_quota_exhausted, failed_layer=storage, q=2 s=1 charged=1`；
  - `test_charge_invariant_holds_under_randomized_configs`：40 组随机
    quota/故障组合，逐笔校验记账恒等式与上限；
  - `test_quota_is_shared_pool_not_per_layer_budget`：2 令牌全被查询重试消耗，
    存储重试被拒。
- **迟到应答**：
  - `test_late_slow_storage_holds_slot_until_real_end_and_keeps_result`：
    存储延迟 250ms、超时 60ms、cap=1；批次返回时断言结果已为
    `storage_timeout` 且 `pool.in_use==1`；同事件循环等待真实结束后
    `in_use==0`、`late_storage_responses==1`，结果仍为超时；
  - `test_late_error_response_also_does_not_change_decision`：迟到的最终错误
    只记录为 `error:LayerTransientError`，定稿不变；
  - `test_second_tile_can_acquire_slot_after_late_call_releases`：
    cap=1 下第二笔在第一笔迟到调用真正释放名额后才拿到槽位并成功，
    `pool.peak==1`；
  - `test_late_response_observable_via_metrics_endpoint`（HTTP API）：
    经 TestClient 发 300ms/60ms 场景，轮询 `/api/drill/metrics` 直到
    `late_storage_responses>=1 且 storage_slots_in_use==0`，再取
    `/api/drill/batches/{id}` 确认冻结结果仍是 `storage_timeout`；
  - `test_http_late_response_releases_engine_slot_after_real_end`：
    经 `httpx.ASGITransport` 打真实 `storage_service` ASGI 应用，验证 HTTP
    驱动下同样的名额/迟到语义。

### 2.2 真实进程端到端冒烟（两种拓扑）

命令：

```bash
bash scripts/live_smoke.sh
```

脚本自动在 8100/8101/8102 端口启动 uvicorn（退出时清理）：

- 拓扑 A：单进程 `app.drill.main:app`（默认进程内两层模拟）；
- 拓扑 B：`app.storage_service.main:app`（:8101）+
  `STORAGE_BACKEND=http STORAGE_URL=http://127.0.0.1:8101` 的 drill（:8102），
  即 `docker-compose.yml` 的接线方式。

每个拓扑运行 `examples/drill_demo.py` 的 9 个场景、共 **28 条内嵌断言**：

```
拓扑 A：== done: 28 checks passed, 0 failed ==
拓扑 B：== done: 28 checks passed, 0 failed ==
ALL LIVE SMOKE CHECKS PASSED
```

完整输出：[`selftest-live.log`](selftest-live.log)。
实测摘录（拓扑 B，HTTP 接线）：

- 共享拆分：`shared-split ok q=2 s=2 charged=2/2`；
- 额度饿死：`shared-starved failed retry_quota_exhausted q=2 s=1 charged=1/1`；
- 迟到：`late-storage failed storage_timeout q=1 s=1`（121ms 定稿），
  随后 `metrics.late_storage_responses=1`、`storage_slots_in_use=0`；
- 拥塞：4 笔 cap=1 + congest → `congest-1 ok (254ms)`，其余 3 笔
  `storage_congested` 且 `S实发=0`；
- 排队：3 笔 cap=1 + wait → 成功耗时 153/306/458ms（严格串行，`pool_peak=1`）；
- 时限截断：`deadline-cut failed deadline_exceeded q=5 s=0 charged=4/5`（500ms），
  `late_query_responses=5`。

### 2.3 curl 样例

命令：

```bash
BASE_URL=http://127.0.0.1:8100 bash examples/curl_examples.sh
```

结果：退出码 0，日志 [`selftest-curl.log`](selftest-curl.log)，包含 6 组请求的
完整 JSON 响应与末尾 `/api/meta`、`/api/drill/history`。

### 2.4 其他核对

- `python3 -m py_compile` 覆盖 `app/`、`examples/drill_demo.py`、`tests/` 全部通过；
- `docker-compose.yml` 与 `examples/scenarios.json` 通过 PyYAML / JSON 解析；
- 控制台内嵌 JS 通过 `node --check`；
- `examples/drill_demo.py --list/--help` 正常；
- 所有测试在 `python3 -m pytest`（cwd=/workspace）下运行，无需 Docker。

---

## 3. 未完成 / 限制 / 建议后续

1. **未实际运行 Docker Compose**：交付沙箱没有 `docker`/`docker compose` 可执行文件，
   也没有守护进程（无 root、无法安装）。已做的替代验证：compose YAML 解析、
   Dockerfile 语法与依赖版本与本地实测环境一致、用两个真实 uvicorn 进程按 compose
   环境变量/URL 接线跑通全部样例与 ASGI 集成测试。在有 Docker 的机器上执行
   `docker compose up --build` 应可直接启动；如构建期 PyPI 解析有差异，
   `requirements.txt` 已锁定本次实测的关键版本。
2. **模拟而非真实瓦片链路**：存储返回确定性瓦片元数据（key 的 sha256/etag/字节数），
   不生成真实 PNG/MVT，也未对接 S3/MinIO 或真实查询服务；故障与时序是演练模型，
   但重试/额度/名额/时限的控制逻辑是真实 asyncio 并发语义。
3. **状态仅内存**：批次历史保留最近 50 批于进程内，无持久化、无多副本共享；
   存储名额池按批次创建（对“一次演练设置一个上限”的语义足够），
   `/api/drill/metrics` 的名额占用是跨批次聚合计数。
4. **无鉴权/无压测**：接口面向本地演练，未加认证与速率限制；未做高并发性能基准
   （测试中的时序裕量按 CI 抖动留了 3–5 倍）。
5. 可选增强（如需要可继续）：把批次改为后台 job + 轮询（当前同步返回，演练规模
   ≤512 笔/600s 时限内可用）；增加 Prometheus 指标导出；为存储服务加可动态调整的
   服务端并发配置接口；把控制台预设与 `scenarios.json` 做成同一份数据源。

---

## 4. 复现入口速查

```bash
# 自动化自测
bash scripts/run_selftest.sh

# 双拓扑真实进程冒烟（自动起停本地 uvicorn）
bash scripts/live_smoke.sh

# Docker（在有 Docker 的环境）
docker compose up --build
docker compose --profile demo up --build demo-runner

# 调用样例
python3 examples/drill_demo.py            # 需先启动服务（:8000）
BASE_URL=http://127.0.0.1:8000 bash examples/curl_examples.sh
```
