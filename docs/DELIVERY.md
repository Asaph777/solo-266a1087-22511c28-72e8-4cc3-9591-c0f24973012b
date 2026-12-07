# 交付核对报告（DELIVERY）——HTTP 存储切换后的批量演练修复

- 任务：修复瓦片演练从进程内存储切到 HTTP 存储后的批量演练问题：
  固定 seed 复现不了注入延时；脚本永久故障返回 503 触发重试；
  要求同输入同 seed 按“瓦片批内位置 + 存储实发序号”对照保证延时一致、
  存储可查采用的脚本延时、模拟故障按脚本类型分型（即使与 HTTP 状态码含义不符）、
  超时按演练时限裁定且迟到回包只观测、读取结束才归还名额、
  批次与存储直连接口都能接收原格式故障序列、Docker Compose 启动并附两后端对照示例；
  交付前核对改动并自测并发复演与故障分型。
- 交付日期：2026-12-07（修复轮）
- 运行环境实测：Linux x86_64（Debian 12，容器内非特权用户，CapEff=0），
  Python 3.11.2，FastAPI 0.165.2，Starlette 1.10.0，Pydantic 2.14.4，
  Uvicorn 0.56.0，httpx 0.29.0，anyio 4.16.0，pytest 9.2.0，Node v22.23.4（仅校验控制台 JS）。
  依赖按 `requirements.txt` 在独立 venv（`/tmp/drill-venv`）中安装验证；
  系统 `/usr/bin/python3` 无 pip/第三方包，故所有实测均用该 venv 解释器
  （`PYTHON=/tmp/drill-venv/bin/python`）。
- 结论：**题目点名的三类缺陷均已修复并有新增自动化测试与真实进程实测；
  全套 60 个 pytest 通过；三进程真实冒烟两套 12 场景各 35/35 检查、
  双后端对照 25/25 断言全过；curl 对照样例退出 0。**
  唯一未在本沙箱执行的是 `docker compose` 本身（环境无 docker 二进制/守护进程、
  无 root/特权，且 GitHub 发行物下载被网络策略重置），已用 YAML 解析 +
  等价三 uvicorn 进程接线完整实测替代。

---

## 1. 缺陷复现（修复前，用 `/tmp/drill-fix/repro.py` 实测）

1. **seed 复现不了注入延时（HTTP 拓扑）**：同一 `seed=20261207`、8 瓦片、
   `delay_ms=20+jitter_ms=80` 的批次跑两遍（ASGI 直连 storage-sim），
   存储侧实际睡眠（响应 `simulated_latency_ms`）按瓦片几乎全部错位
   （A/B 两遍 0/8 同值；concurrency=8 vs 1 也是 0/8）。
   根因有两处：
   - `app/storage_service/main.py` 的 `script.attempt(attempt_index)`
     不传 RNG，`FaultScript.attempt` 默认 `random.Random()` 由系统熵播种，
     存储端抖动与批次 seed 完全无关；
   - 引擎 `run_batch` 创建**一个共享 `random.Random(cfg.seed)`** 传给所有瓦片、
     两层、所有尝试，抖动抽取顺序依赖协程调度/并发先后，坐标与延时没有绑定关系。
2. **永久故障借 503 触发重试（HTTP 拓扑）**：
   `storage_fault={"fail_times":1,"fail_kind":"permanent"}`
   （`error_status` 默认 503）经 `HttpStorageBackend` 时，旧代码只按
   HTTP 状态码分型（`404/410` 才永久，其余一律 `LayerTransientError`），
   于是第一笔 503 被当成可重试临时错误，第 2 次发出越过 `fail_times` 后成功：
   实测结果 `status=ok reason=None storage_attempts=2 quota_charged=1`
   （进程内后端因 `raise_for_spec` 按 outcome 分型而表现正确，这也是 44 个旧测试
   全部通过却没拦住该回归的原因——旧场景的永久故障都显式带了 `status:404`）。
3. 对照能力缺失：存储服务只在 `/control/metrics.recent_events` 留了简略
   `fault_response` 事件（无采用延时、无瓦片位置/seed/批次坐标），
   无法回答“存储执行过的尝试用了什么脚本延时”；存储直连接口只有
   base64 头一种收脚本方式。

题目强调但基线已正确实现、本轮回归测试重点守护的不变量：
超时竞速按 `min(层超时, 剩余总时限)` 裁定且不取消底层任务；
迟到回包只计数/入事件流、不改定稿；存储名额在尝试任务真正结束的
`done_callback` 才归还。相关旧测试（`test_late_response.py`、
`test_deadline_guards.py`、`test_api.py` 轮询用例、
`test_storage_http_backend.py`）在改动后全部继续通过。

---

## 2. 修复内容（逐条对应需求）

### 2.1 坐标确定性复演：延时是 `(seed, 批内位置, 层, 尝试序号)` 的纯函数

- `app/common/faults.py` 新增：
  - `coordinate_seed_key(seed, tile_position, layer, attempt_index)`：
    稳定键 `tile-drill-replay-v1|seed=…|pos=…|layer=query|storage|attempt=…`；
  - `coordinate_rng(...)`：用该字符串播种的全新 `random.Random`
    （Python 对 str 种子做 sha512 播种，跨进程/跨次运行稳定）；
  - `resolve_attempt(script, *, seed, tile_position, layer, attempt_index)`：
    用坐标 RNG 解析 `AttemptSpec`。
  - 保留 `FaultScript.attempt(index, rng=None)` 旧签名与语义，旧测试与直接调用不受影响。
- `app/drill/engine.py`：
  - `run_batch` 不再创建跨瓦片共享 RNG；`cfg.seed` 为空时每批随机铸造一个
    种子并写回 `cfg.seed`（响应 `config.seed` 回显，任何批次可复演）；
  - `_Run` 新增 `batch_id/seed/tile_position`；每次 dispatch 前用坐标
    `resolve_attempt` 解析本次脚本，dispatch 事件新增结构化字段
    `delay_ms`、`outcome`（并在 detail 中写明坐标与采用延时）；
    传给层的是**同一坐标键的全新 RNG**，保证事件记录值与层内解析值一致；
  - 存储调用构造 `AttemptCorrelation(batch_id, seed, tile_position, tile_id)`
    透传给驱动；查询层签名同步兼容 `corr`（不使用）。
- `app/drill/layers.py`：
  - 新增 `AttemptCorrelation`；`QueryLayerSim/StorageLayerSim/HttpStorageBackend`
    的 `invoke` 统一增加 `corr` 关键字；
  - 进程内存储与查询层直接使用引擎传入的坐标 RNG，顺序无关；
  - `HttpStorageBackend` 新增 `X-Batch-Id / X-Tile-Position / X-Tile-Id /
    X-Drill-Seed` 头（原 `X-Fault-Script` 仍为 base64 的**原格式**
    `FaultScript.to_dict()`， wire 格式不变）。
- `app/storage_service/main.py`：
  - 从相关头解析 seed/position/batch/tile 坐标；有坐标时用
    `resolve_attempt(..., layer="storage")` 解析（与引擎同一函数、同一键），
    无坐标的临时直连保留旧的熵 RNG 行为；
  - 每个响应（成功与故障）都带 `X-Fault-Outcome`、`X-Fault-Delay-Ms`
    头与 JSON 字段 `fault_outcome / resolved_delay_ms / seed / tile_position /
    batch_id`；
  - 新增**执行尝试日志** `metrics.attempts`（deque，默认 2000 条，
    `STORAGE_ATTEMPT_LOG_MAXLEN` 可调）与全局 `seq`，每条记录
    `seq/batch_id/tile_id/key/tile_position/seed/attempt_index/attempt_no/
    script_outcome/delay_ms（实际 sleep 的解析延时）/script_status/
    http_status/latency_ms/resolved_via/message`；
  - 新增 `GET /control/attempts`（按 `batch_id/seed/tile_position/key/outcome`
    过滤 + `limit`）；`/control/metrics` 增加 `attempts_recorded` 与
    `recent_attempts`；
  - 新增 `POST /control/fault/resolve`：请求体即原格式 FaultScript
    （+可选坐标），返回解析预览，不执行延时；
  - 新增 `POST /tiles/{key:path}`：请求体即原格式 FaultScript
    （顶层含 `sequence/delay_ms/jitter_ms/fail_times/fail_kind/...`，
    另可带 `seed/tile_position/attempt_index/batch_id/tile_id/slot_wait_ms`），
    与 GET 头方式共用 `_serve_tile_read` 执行核心（信号量、延时、分型响应、
    尝试日志、finally 释放名额）。
- `app/drill/schemas.py`：`EventOut` 增加 `delay_ms: float | None`、
  `outcome: str | None`，批次响应即可携带每次尝试的采用延时（旧客户端忽略未知字段即可）。
- `app/drill/static/index.html`：表单新增 `seed` 与存储 `jitter_ms` 输入，
  payload 携带二者，批次标题显示回显 seed；新增两个预设
  （“固定seed抖动复演(换并发顺序对照)”“永久故障伪装成503(按脚本类型不重试)”）；
  `node --check` 通过。

实测对照（修复后，真实三进程冒烟 + curl 输出，seed=20261207，8 瓦片
`delay=15 jitter=60`）：HTTP 后端与进程内后端、以及不同存储进程之间，
`pos=0..7` 的采用延时逐位相同：

```
pos=0 63.2169  pos=1 18.1055  pos=2 24.2204  pos=3 16.1501
pos=4 54.9785  pos=5 62.3643  pos=6 40.6711  pos=7 53.2040
```

且并发 8/cap8 与并发 1/cap1 两遍复演的事件地图完全相等；
`GET /control/attempts?seed=...` 日志值与 drill 事件 `delay_ms` 精确相等
（新测试断言容差 1e-6）。

### 2.2 故障按脚本类型分型，HTTP 状态码仅作载体

- `HttpStorageBackend.invoke` 重写分类：优先读响应回显的
  `X-Fault-Outcome`（其次 JSON `fault_outcome`），映射为
  `LayerPermanentError / LayerTimeoutError / LayerTransientError`；
  即使 HTTP 状态是 503 甚至 200，只要脚本 outcome=permanent，引擎就在
  存储阶段的 `isinstance(race.error, LayerPermanentError)` 分支定稿
  `storage_permanent_error`、`storage_attempts=1`、不扣额度、不重试。
- 缺少回显时（旧/外部存储对等端、存储自身信号量拥塞 503
  `storage_server_congested`）依次回退到“本地坐标解析的脚本 outcome”与
  “HTTP 404/410→永久，其余→临时”的旧启发式，保证基础设施错误仍可重试。
- 引擎侧既有分型逻辑（永久立即终态；脚本按时返回的 `timeout` 抛
  `LayerTimeoutError` → `storage_timeout` 并走额度/重试循环；竞速超时与
  脚本 timeout 两条路径都收敛到同一原因码）保持不变。
- 原格式序列在所有入口原样接收：批次 API 的 `FaultScriptSpec.sequence`
  为 `list[dict]`（条内 `status/outcome` 不做枚举/范围限制）；
  存储 GET 头走宽容的 `FaultScript.from_dict`；存储 POST/resolve 用
  `FaultDirectBody`（同样保留自由 `sequence`）。
- 新增回归场景进 `examples/scenarios.json`（9→12 个），其中
  `permanent-fault-disguised-503` 与 `transient-fault-disguised-404`
  会在 Compose demo-runner（真实 HTTP 接线）中直接守护该修复：
  旧 HTTP 代码下前者会变成 `ok s=2` 而 FAIL，新代码下
  `failed/storage_permanent_error/s=1/charged=0` 与
  `ok/s=2/charged=1` 均符合预期。

### 2.3 时限裁定 / 迟到观测 / 名额归还（核对并加测，逻辑保持）

- 超时预算仍为 `min(层超时, remaining deadline)`；新增
  `tests/test_fault_typing.py::test_http_deadline_clips_attempt_budget_and_orphan_settles_slot`
  在 HTTP 拓扑下验证 `deadline_ms=150 / storage_timeout=400 / delay=500`
  时终态为 `deadline_exceeded`、`storage_attempts=1`、批次返回时
  `pool.in_use==1`，孤儿调用真实结束（500ms）后回调归还名额且
  `late_storage_responses==1`。
- 既有 `test_http_late_response_releases_engine_slot_after_real_end`、
  `test_late_response.py`、`test_api.py::test_late_response_observable_via_metrics_endpoint`
  全部继续通过，确认本轮重构（坐标 RNG、分类重写、存储服务重构）没有破坏
  “超时不取消、结束才还名额、迟到不改快照”的语义。

### 2.4 Docker Compose 与两后端 API 对照示例

- `docker-compose.yml`：
  - 新增 `tile-drill-inproc` 服务（同一镜像、`STORAGE_BACKEND=inprocess`、
    宿主 `8002:8000`、带健康检查），与 HTTP 后端 `tile-drill`（:8000）并列；
  - 新增 `compare-runner`（profile `compare`），在 compose 网络内运行
    `examples/compare_backends.py`，URL 指向 `tile-drill:8000`、
    `tile-drill-inproc:8000`、`storage-sim:8001`，并依赖三者健康；
  - `storage-sim` 增加 `STORAGE_ATTEMPT_LOG_MAXLEN` 环境变量；
  - 原 `demo-runner`（profile `demo`）保留，现跑 12 场景。
- 新增 `examples/compare_backends.py`（**仅标准库**，镜像内可直接运行）：
  对两个 drill 各跑同 seed 两遍（concurrency 8/cap8 与 concurrency 1/cap1），
  从事件 `delay_ms` 构建 `(位置→尝试)` 地图，断言：批内两遍一致、
  两后端跨实现一致、延时有真实散布；再对两后端跑分型矩阵
  （permanent/503、permanent/200、transient/404→恢复）；
  若 storage 直连可达，用 `/control/attempts` 按 `batch_id/seed` 三方核对，
  并演示 `POST /tiles/{key}` 原格式序列与尝试记录。共 **25 项断言**，
  失败退出码 1。
- 新增 `examples/curl_backend_compare.sh`：curl 版对照（健康检查、同 seed
  复演的逐位置延时打印、两后端 503 永久/404 临时分型、存储直连 POST 原格式
  序列、尝试日志与 metrics）；Python 格式化片段兼容 Python 3.11
  （已修复首版 f-string 反斜杠语法问题）。
- `scripts/live_smoke.sh`：在原有 A（单进程 inproc :8100）+
  B（storage :8101 + HTTP drill :8102）两套 12 场景 demo 之后，
  追加运行 `compare_backends.py`（三 URL 指向上述端口）与
  `curl_backend_compare.sh`（输出存 `$LOGDIR/curl-backend-compare.log`）。
- `scripts/run_selftest.sh` 改为 `PY="${PYTHON:-python3}"`，便于在无系统依赖的
  环境用指定解释器跑（本沙箱即 `PYTHON=/tmp/drill-venv/bin/python`）。

### 2.5 新增/修改文件清单

| 文件 | 变更 |
|---|---|
| `app/common/faults.py` | 新增坐标键/坐标 RNG/`resolve_attempt`（+38 行） |
| `app/drill/layers.py` | `AttemptCorrelation`；三 `invoke` 签名加 `corr`；HTTP 头坐标；响应回显分型权威分类重写 |
| `app/drill/engine.py` | 批次 seed 铸造回显；`_Run` 坐标字段；dispatch 坐标解析+事件 `delay_ms/outcome`；传 correlation |
| `app/drill/schemas.py` | `EventOut` 增加 `delay_ms/outcome` |
| `app/storage_service/main.py` | 坐标确定性解析；尝试日志与 `/control/attempts`；`POST /tiles/{key}`；`POST /control/fault/resolve`；响应回显；指标扩展（版本 1.1.0） |
| `app/drill/static/index.html` | seed/jitter 控件、两个预设、seed 回显 |
| `examples/scenarios.json` | 9→12 场景（两个分型回归 + 一个 seed 复演） |
| `examples/compare_backends.py` | 新增双后端对照运行器（25 断言） |
| `examples/curl_backend_compare.sh` | 新增 curl 对照示例 |
| `docker-compose.yml` | 新增 `tile-drill-inproc` 与 `compare-runner` profile |
| `scripts/run_selftest.sh` / `scripts/live_smoke.sh` | PYTHON 可覆盖；冒烟追加对照与 curl 对照 |
| `tests/test_seed_replay.py` | 新增 7 用例 |
| `tests/test_fault_typing.py` | 新增 6 用例 |
| `README.md` / `docs/DELIVERY.md` | 契约、端点、示例、实测与限制更新 |
| `docs/selftest-pytest.log` / `selftest-live.log` / `selftest-curl.log` / `selftest-curl-backend-compare.log` | 本轮重新实测留存 |

---

## 3. 实测记录（可复现命令与结果）

### 3.1 自动化测试

```bash
PYTHON=/tmp/drill-venv/bin/python bash scripts/run_selftest.sh
# 等价：/tmp/drill-venv/bin/python -m pytest tests -v
```

结果：**60 passed, 1 warning in 10.04s**（warning 仅为 Starlette TestClient
对 httpx 的弃用提示）。完整逐用例日志：[`selftest-pytest.log`](selftest-pytest.log)。

- 旧 44 用例全部仍通过（共享额度不变量、迟到/名额、时限闸门、API、
  ASGI HTTP 后端、12 场景参数化等）。
- 新增 13 个测试函数 + 3 个新场景参数化，全部 PASSED（日志中可逐一核对）。
- 关键新增断言：
  - `test_http_seeded_replay_correlates_events_with_storage_attempt_log`：
    同一 seed 两遍（concurrency 8/cap8 与 concurrency 1/cap1）的
    `(pos,attempt)->delay_ms` 地图彼此相等、各 8 条存储日志地图相等、
    与 drill 事件值差 < 1e-6；
  - `test_inprocess_seeded_replay_matches_by_tile_position_across_ordering`：
    进程内后端两种并发/容量下事件延时地图相等且等于 `resolve_attempt` 规范值；
  - `test_permanent_script_with_default_503_is_terminal_over_http`：
    终态 `storage_permanent_error/s=1/charged=0`，存储日志
    `script_outcome=permanent, http_status=503`；
  - `test_permanent_sequence_masked_as_http_200_still_terminal`、
    `test_transient_script_masked_as_404_is_retried_and_recovers`
    （`ok/s=2/charged=1`）、
    `test_scripted_timeout_returned_on_time_is_timeout_fault_and_retryable`
    （quota=0 → `storage_timeout`+`retry_blocked_reason`；quota=1 → 恢复 s=2）；
  - `test_storage_direct_post_accepts_original_sequence_and_typing`：
    `POST /tiles/...` 原格式序列 permanent+503 → 503 +
    `X-Fault-Outcome: permanent`，`/control/attempts` 可查；
    `/control/fault/resolve` 正确解析序列项。

### 3.2 三进程真实端到端冒烟（两种后端 + 对照）

```bash
PYTHON=/tmp/drill-venv/bin/python LOGDIR=/tmp/drill-smoke-final \
  bash scripts/live_smoke.sh
```

脚本在 8100（inproc drill）、8101（storage-sim）、8102（HTTP drill）
起真实 uvicorn，退出时清理。结果（[`selftest-live.log`](selftest-live.log)）：

```
拓扑 A（单进程 inproc）：== done: 35 checks passed, 0 failed ==
拓扑 B（drill -> storage-sim HTTP）：== done: 35 checks passed, 0 failed ==
双后端对照 compare_backends.py：== compare done: 25 checks passed, 0 failed ==
curl_backend_compare.sh：exit 0（格式化输出无 SyntaxError）
ALL LIVE SMOKE CHECKS PASSED   （脚本退出码 0）
```

12 场景 × 两套拓扑的关键实测（HTTP 拓扑摘录）：

- `perm-503-mask`：`failed q=1 s=1 charged=0 reason=storage_permanent_error`
  （修复前同载荷在 HTTP 下为 `ok s=2 charged=1`）；
- `trans-404-mask`：`ok q=1 s=2 charged=1`；
- `seeded-jitter-replay`：8/8 成功、`storage_attempts` 合计 8、扣额度 0；
- 旧场景行为不变：`shared-starved retry_quota_exhausted q=2 s=1`、
  `late-storage storage_timeout` 且 metrics `late_storage_responses=1 /
  storage_slots_in_use=0`、congest 3 笔 `storage_congested` 且 S 实发合计 1、
  wait 队列 `pool_peak=1`、`deadline-cut deadline_exceeded q=5 s=0
  late_query_responses=5`。

对照脚本关键输出（25 项全 PASS）：

```
[PASS] HTTP-backend same seed -> identical per-position/attempt delays under concurrency 8 vs 1
[PASS] inproc-backend same seed -> identical per-position/attempt delays under concurrency 8 vs 1
[PASS] SAME seed+inputs -> identical coordinate delays on HTTP vs in-process backend
       coordinate delays (pos: delay_ms): pos=0=63.2169 ... pos=7=53.2040（两后端逐位相同，spread=47.07ms）
[PASS] storage log has 8 executed attempts for HTTP parallel/serial run
[PASS] HTTP drill events == storage adopted delays for parallel/serial run
[PASS] HTTP/inproc permanent script behind HTTP 503/200 is terminal (no retry)
[PASS] HTTP/inproc transient script behind HTTP 404 is retried and recovers
[PASS] storage direct POST accepts original sequence and types permanent/503
[PASS] storage /control/attempts records the adopted script delay/type
```

curl 对照日志（已留存 [`selftest-curl-backend-compare.log`](selftest-curl-backend-compare.log)，
关键片段并入 `docs/selftest-live.log` 尾部）显示同一 seed 在
:8102（HTTP）与 :8100（inproc）的 8 个位置延时打印完全一致，
两后端分型请求均为 `failed storage_permanent_error s=1 charged=0` 与
`ok s=2 charged=1`；存储直连 POST 返回
`HTTP/1.1 503` + `x-fault-outcome: permanent`，尝试日志记录
`script_outcome=permanent, delay_ms=0.0, http_status=503`。

### 3.3 既有 curl 样例

```bash
# 对真实 uvicorn（:8300，inproc）执行 examples/curl_examples.sh
BASE_URL=http://127.0.0.1:8300 PYTHON=/tmp/drill-venv/bin/python \
  bash examples/curl_examples.sh   # 退出码 0
```

日志：[`selftest-curl.log`](selftest-curl.log)（6 组请求完整响应）。

### 3.4 其他核对

- `python -m py_compile` 覆盖 `app/` 全部模块、`examples/compare_backends.py`、
  `examples/drill_demo.py`、新增/修改测试，全部通过；
- `docker-compose.yml` 经 PyYAML 解析，5 个服务（storage-sim / tile-drill /
  tile-drill-inproc / demo-runner[profile demo] / compare-runner[profile compare]）
  端口、环境、健康检查、依赖条件与命令正确；`examples/scenarios.json` JSON 合法（12 场景）；
- 控制台内嵌 JS 抽出后 `node --check` 通过；
- `examples/compare_backends.py --help` 可正常解析参数；
- 修复过程中用独立复现脚本（`/tmp/drill-fix/repro.py`、`verify_fix.py`）
  在修复前后对比确认缺陷消失；这些脚本在仓库外的临时目录，不进入交付物。

---

## 4. Docker Compose 状态与在有 Docker 环境的验证入口

本沙箱：`which docker` 无结果、无 `/var/run/docker.sock`、
`CapEff=0`（无 root/特权），无法运行守护进程；尝试从 GitHub 下载
`docker-compose` 独立二进制时 TLS 被重置（pypi.org 可达但 github.com 发行物不可达）。
因此**未实际执行 `docker compose up --build`**。已做的等价验证：

1. Compose YAML 解析与人工逐项核对（镜像 Dockerfile 同一份、
   `requirements.txt` 锁定版本与本地 venv 实测安装版本一致）；
2. 用 venv 的真实 uvicorn 按 compose 中完全相同的模块、环境变量
   （`STORAGE_BACKEND=http STORAGE_URL=http://127.0.0.1:8101`）、
   端口拓扑与健康检查 URL 起三个进程，跑通全部场景与对照；
3. Compose 内 `compare-runner` 的命令就是
   `python /app/examples/compare_backends.py --http-url http://tile-drill:8000
   --inproc-url http://tile-drill-inproc:8000 --storage-url http://storage-sim:8001`，
   该脚本仅用标准库且已用等价的本地三进程 URL 实测 25/25。

在有 Docker 的机器上预期一键验证：

```bash
docker compose up --build                       # 三个常驻服务：:8000 / :8002 / :8020
docker compose --profile demo up --build demo-runner     # 12 场景 35 检查
docker compose --profile compare up --build compare-runner # 25 项对照
# 宿主机 curl 对照：
bash examples/curl_backend_compare.sh
```

---

## 5. 未完成项 / 限制 / 后续建议

1. **未在本沙箱实跑 Docker Compose**（环境限制，非代码问题）；
   建议在 CI 或有 Docker 的机器上补一次 `docker compose up --build` +
   两个 profile runner 的留痕（命令与预期输出见第 4 节）。
2. 沙箱内为验证而建的 venv 位于 `/tmp/drill-venv`（非仓库内容）；
   评测环境若直接用系统 `python3 -m pytest`，需先按
   `requirements.txt` / `requirements-dev.txt` 安装依赖
   （本沙箱系统 Python 无 pip，是用 get-pip 在 venv 中安装的）。
3. 演练仍是行为模拟器：瓦片内容为确定性元数据/校验和，非真实 PNG/MVT，
   未接 S3/MinIO/真实查询服务与鉴权。
4. 状态均为进程内存：批次历史最近 50 批；存储尝试日志为每个 storage-sim
   进程的内存 deque（默认 2000 条）；多副本/重启场景不保留对照记录。
   跨进程复演对照依赖“同一镜像内 `app.common.faults` 同一份确定性算法”，
   若未来把存储服务换成外部实现，需要它实现相同坐标派生或改由引擎下发
   已解析 spec（当前未做该协商头，刻意保持原格式脚本为唯一线格式）。
5. 未做高并发压测与性能基准；时序测试留有调度裕量。
6. 可选增强：把 `/control/attempts` 接入控制台展示；为存储服务加
   按 `batch_id` 清空日志的控制接口与 Prometheus 指标；
   把控制台预设与 `scenarios.json` 合并为单一数据源。

---

## 6. 复现入口速查

```bash
# 全量自动化（60 用例）
PYTHON=python3 bash scripts/run_selftest.sh

# 三进程真实冒烟 + 双后端对照（35+35+25 检查）
PYTHON=python3 bash scripts/live_smoke.sh

# 仅双后端对照（需先按 README 第 3 节起服务，或 docker compose up）
python3 examples/compare_backends.py

# curl 对照
bash examples/curl_backend_compare.sh

# Docker（有 Docker 的环境）
docker compose up --build
docker compose --profile demo up --build demo-runner
docker compose --profile compare up --build compare-runner
```
