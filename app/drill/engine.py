"""Core drill engine: per-tile two-layer retry state machine.

Semantics implemented here (see README for the operator-facing contract):

* A batch runs its tiles concurrently, bounded by ``batch_concurrency``.
* Each tile goes through layer 1 (query-service) then layer 2 (object
  storage).  Every tile that reaches the storage phase issues a real storage
  read via the configured storage driver.
* Each layer has its own attempt timeout (``query_timeout_ms`` /
  ``storage_timeout_ms``) and its own fault script.
* One shared retry quota per tile (``retry_quota``).  The first dispatch of
  each layer is the baseline attempt and costs nothing; **every dispatch from
  the 2nd attempt onwards at EITHER layer charges exactly one token from the
  same shared pool**, before the dispatch is sent.
* The per-tile total deadline (``deadline_ms``) is checked before every new
  dispatch; an attempt's race budget is also clipped to the remaining
  deadline.  Once the run is finalised, no further dispatch can happen.
* A layer timeout wins the caller-side race but does not cancel the underlying
  attempt task.  For storage, the concurrency slot is released only from the
  attempt task's done callback (i.e. when the call really ends).  The late
  outcome is recorded as an observation and never changes the final result.
* When storage slots are full the operator chooses ``congest`` (immediate
  ``storage_congested`` failure) or ``wait`` (bounded by ``slot_wait_ms`` and
  the remaining deadline).
"""

from __future__ import annotations

import asyncio
import random
import time
import uuid
from dataclasses import dataclass, field
from typing import Any

from ..common.errors import (
    LayerPermanentError,
    LayerTransientError,
    LayerTimeoutError,
)
from ..common.faults import (
    SEED_LAYER_QUERY,
    SEED_LAYER_STORAGE,
    FaultScript,
    coordinate_rng,
    resolve_attempt,
)
from .layers import AttemptCorrelation, QueryLayerSim, StorageLayerSim, TileJob
from .metrics import DrillMetrics
from .slots import SlotCongested, SlotPool, SlotWaitTimeout

# ---- Stable reason codes returned to the operator -------------------------
REASON_OK = None
REASON_QUERY_TIMEOUT = "query_timeout"
REASON_QUERY_TRANSIENT = "query_transient_error"
REASON_QUERY_PERMANENT = "query_permanent_error"
REASON_QUERY_INTERNAL = "query_internal_error"
REASON_STORAGE_TIMEOUT = "storage_timeout"
REASON_STORAGE_TRANSIENT = "storage_transient_error"
REASON_STORAGE_PERMANENT = "storage_permanent_error"
REASON_STORAGE_INTERNAL = "storage_internal_error"
REASON_QUOTA_EXHAUSTED = "retry_quota_exhausted"
REASON_DEADLINE = "deadline_exceeded"
REASON_CONGESTED = "storage_congested"
REASON_SLOT_WAIT = "storage_slot_wait_timeout"
REASON_INTERNAL = "internal_error"


@dataclass
class TileFaultOverrides:
    query: FaultScript | None = None
    storage: FaultScript | None = None


@dataclass
class DrillConfig:
    query_timeout_ms: float = 1500.0
    storage_timeout_ms: float = 1200.0
    deadline_ms: float = 8000.0
    retry_quota: int = 3
    storage_concurrency: int = 4
    batch_concurrency: int = 16
    slot_full_policy: str = "wait"  # "wait" | "congest"
    slot_wait_ms: float = 2000.0
    query_fault: FaultScript = field(default_factory=FaultScript)
    storage_fault: FaultScript = field(default_factory=FaultScript)
    tile_faults: dict[str, TileFaultOverrides] = field(default_factory=dict)
    seed: int | None = None

    def query_script_for(self, job: TileJob) -> FaultScript:
        override = self.tile_faults.get(job.tile_id)
        if override is not None and override.query is not None:
            return override.query
        return self.query_fault

    def storage_script_for(self, job: TileJob) -> FaultScript:
        override = self.tile_faults.get(job.tile_id)
        if override is not None and override.storage is not None:
            return override.storage
        return self.storage_fault

    def echo(self) -> dict[str, Any]:
        return {
            "query_timeout_ms": self.query_timeout_ms,
            "storage_timeout_ms": self.storage_timeout_ms,
            "deadline_ms": self.deadline_ms,
            "retry_quota": self.retry_quota,
            "storage_concurrency": self.storage_concurrency,
            "batch_concurrency": self.batch_concurrency,
            "slot_full_policy": self.slot_full_policy,
            "slot_wait_ms": self.slot_wait_ms,
            "seed": self.seed,
            "query_fault": self.query_fault.to_dict(),
            "storage_fault": self.storage_fault.to_dict(),
            "tile_faults": {
                tid: {
                    "query": ov.query.to_dict() if ov.query else None,
                    "storage": ov.storage.to_dict() if ov.storage else None,
                }
                for tid, ov in self.tile_faults.items()
            },
        }


@dataclass
class _Run:
    job: TileJob
    cfg: DrillConfig
    batch_id: str
    seed: int
    tile_position: int
    loop: asyncio.AbstractEventLoop
    start: float
    deadline: float
    quota_left: int
    q_attempts: int = 0
    s_attempts: int = 0
    quota_charged: int = 0
    late_responses: int = 0
    events: list[dict[str, Any]] = field(default_factory=list)
    finalized: bool = False
    result: dict[str, Any] | None = None
    tile_data: dict[str, Any] | None = None
    last_failure_reason: str | None = None
    retry_blocked_reason: str | None = None


class DrillEngine:
    def __init__(
        self,
        query_layer: Any | None = None,
        storage_layer: Any | None = None,
        metrics: DrillMetrics | None = None,
    ) -> None:
        self.query_layer = query_layer or QueryLayerSim()
        self.storage_layer = storage_layer or StorageLayerSim()
        self.metrics = metrics or DrillMetrics()
        # Strong references to detached attempt tasks until they actually end.
        self._background: set[asyncio.Task[Any]] = set()
        # The slot pool of the most recent batch (useful for tests/inspection;
        # the pool itself is also kept alive by settle callbacks).
        self.last_pool: SlotPool | None = None

    # ------------------------------------------------------------------ batch
    async def run_batch(
        self, cfg: DrillConfig, jobs: list[TileJob]
    ) -> dict[str, Any]:
        batch_id = uuid.uuid4().hex[:12]
        wall_start = time.perf_counter()
        metrics = self.metrics
        metrics.batches += 1
        metrics.tiles_total += len(jobs)

        pool = SlotPool(cfg.storage_concurrency, metrics=metrics)
        self.last_pool = pool
        batch_gate = asyncio.Semaphore(max(1, cfg.batch_concurrency))

        # Every batch gets a concrete replay seed: callers that pass ``seed``
        # reproduce exactly; callers that omit it get a freshly minted seed
        # echoed back in ``config.seed`` so the run itself is replayable.
        if cfg.seed is None:
            cfg.seed = random.Random().randrange(0, 2**31 - 1)
        batch_seed = cfg.seed

        async def _one(index: int, job: TileJob) -> dict[str, Any]:
            async with batch_gate:
                return await self._run_tile(
                    batch_id, index, job, cfg, pool, batch_seed
                )

        results = await asyncio.gather(
            *[_one(i, job) for i, job in enumerate(jobs)]
        )

        elapsed_ms = (time.perf_counter() - wall_start) * 1000.0
        ok_count = sum(1 for r in results if r["status"] == "ok")
        failed_count = len(results) - ok_count
        metrics.tiles_ok += ok_count
        metrics.tiles_failed += failed_count

        return {
            "batch_id": batch_id,
            "created_at": time.time(),
            "elapsed_ms": round(elapsed_ms, 2),
            "total": len(jobs),
            "ok": ok_count,
            "failed": failed_count,
            "batch_concurrency": cfg.batch_concurrency,
            "storage_concurrency": cfg.storage_concurrency,
            "slot_full_policy": cfg.slot_full_policy,
            "pool_peak_in_use": pool.peak,
            "pool_in_use_at_return": pool.in_use,
            "config": cfg.echo(),
            "results": results,
        }

    # ------------------------------------------------------------- per tile
    async def _run_tile(
        self,
        batch_id: str,
        index: int,
        job: TileJob,
        cfg: DrillConfig,
        pool: SlotPool,
        seed: int,
    ) -> dict[str, Any]:
        loop = asyncio.get_running_loop()
        start = loop.time()
        run = _Run(
            job=job,
            cfg=cfg,
            batch_id=batch_id,
            seed=seed,
            tile_position=index,
            loop=loop,
            start=start,
            deadline=start + max(1.0, cfg.deadline_ms) / 1000.0,
            quota_left=max(0, cfg.retry_quota),
        )
        self._event(run, "system", "batch_start", None,
                   detail=f"batch={batch_id} index={index} key={job.storage_key()} "
                          f"deadline={cfg.deadline_ms:.0f}ms quota={cfg.retry_quota}")

        try:
            await self._run_query_phase(run)
            if not run.finalized:
                await self._run_storage_phase(run, pool)
        except asyncio.CancelledError:
            # Client/gone or shutdown: do not fabricate a result.  Detached
            # storage attempts still settle their slots via callbacks.
            raise
        except Exception as exc:  # pragma: no cover - defensive
            self._event(run, "system", "unexpected_error", None,
                        detail=f"{type(exc).__name__}: {exc}")
            self._finalize(run, "failed", REASON_INTERNAL,
                           f"演练引擎内部错误: {type(exc).__name__}: {exc}")

        if run.result is None:
            self._finalize(run, "failed", REASON_INTERNAL, "演练未产生结果")
        return run.result  # type: ignore[return-value]

    # -------------------------------------------------------- layer 1: query
    async def _run_query_phase(self, run: _Run) -> None:
        cfg = run.cfg
        while not run.finalized:
            remaining_ms = self._remaining_ms(run)
            if remaining_ms <= 0:
                self._event(run, "gate", "deadline_reached", run.q_attempts,
                            detail="单笔总时限已到，查询层循环停止，不再发出新调用")
                self._finalize(
                    run, "failed", REASON_DEADLINE,
                    f"单笔总时限 {cfg.deadline_ms:.0f}ms 已到，查询层不再发出新调用",
                    failed_layer="query",
                )
                return

            attempt_no = run.q_attempts + 1
            charged = 0
            if attempt_no >= 2 and run.quota_left <= 0:
                self._deny_retry_quota(run, "query", attempt_no)
                return
            if attempt_no >= 2:
                run.quota_left -= 1
                run.quota_charged += 1
                charged = 1
                self.metrics.quota_charged += 1

            run.q_attempts = attempt_no
            self.metrics.query_dispatches += 1
            script = cfg.query_script_for(run.job)
            attempt_index = attempt_no - 1
            # Resolve the script behaviour from the stable coordinates
            # (seed, batch position, layer, attempt ordinal).  A fresh RNG per
            # attempt keeps jitter independent of concurrent dispatch order.
            spec = resolve_attempt(
                script,
                seed=run.seed,
                tile_position=run.tile_position,
                layer=SEED_LAYER_QUERY,
                attempt_index=attempt_index,
            )
            call_rng = coordinate_rng(
                run.seed, run.tile_position, SEED_LAYER_QUERY, attempt_index
            )
            self._event(
                run, "query", "dispatch", attempt_no, charged=charged,
                detail=f"查询服务层第 {attempt_no} 次发出"
                       f"{'（扣共享额度 1）' if charged else '（首次，不扣额度）'}"
                       f"；本层超时上限 {cfg.query_timeout_ms:.0f}ms"
                       f"；脚本采用延时 {spec.delay_ms:.2f}ms、类型 {spec.outcome}",
                delay_ms=spec.delay_ms,
                outcome=spec.outcome,
            )

            budget_ms = min(cfg.query_timeout_ms, remaining_ms)
            race = await self._race_attempt(
                lambda: self.query_layer.invoke(
                    run.job, script, attempt_index, call_rng
                ),
                budget_ms,
            )

            if not race.timed_out and race.error is None:
                self._event(run, "query", "attempt_ok", attempt_no,
                            detail="查询服务层应答成功，进入对象存储读取阶段")
                return

            _label, kind_detail = self._classify_error(race)
            if not race.timed_out and isinstance(race.error, LayerPermanentError):
                self._event(run, "query", "attempt_permanent_error", attempt_no,
                            detail=kind_detail)
                self._finalize(
                    run, "failed", REASON_QUERY_PERMANENT,
                    f"查询服务层返回不可重试错误：{race.error}",
                    failed_layer="query",
                )
                return

            if race.timed_out:
                run.last_failure_reason = REASON_QUERY_TIMEOUT
                self._event(run, "query", "attempt_timeout", attempt_no,
                            detail=f"查询层在 {budget_ms:.0f}ms 内未应答，"
                                   "调用未被取消；其真实结束只记为迟到应答")
                self._watch_late(run, race.task, "query", attempt_no)
            elif isinstance(race.error, LayerTimeoutError):
                run.last_failure_reason = REASON_QUERY_TIMEOUT
                self._event(run, "query", "attempt_timeout", attempt_no,
                            detail=kind_detail)
            elif isinstance(race.error, LayerTransientError):
                run.last_failure_reason = REASON_QUERY_TRANSIENT
                self._event(run, "query", "attempt_error", attempt_no,
                            detail=f"{REASON_QUERY_TRANSIENT}: {kind_detail}")
            else:
                run.last_failure_reason = REASON_QUERY_INTERNAL
                self._event(run, "query", "attempt_error", attempt_no,
                            detail=f"{REASON_QUERY_INTERNAL}: {kind_detail}")

            # Transient / timeout -> loop; the top-of-loop guards decide
            # whether another dispatch (and quota charge) is allowed.

    # ------------------------------------------------------- layer 2: storage
    async def _run_storage_phase(self, run: _Run, pool: SlotPool) -> None:
        cfg = run.cfg
        while not run.finalized:
            remaining_ms = self._remaining_ms(run)
            if remaining_ms <= 0:
                self._event(run, "gate", "deadline_reached", run.s_attempts,
                            detail="单笔总时限已到，存储层循环停止，不再发出新调用")
                self._finalize(
                    run, "failed", REASON_DEADLINE,
                    f"单笔总时限 {cfg.deadline_ms:.0f}ms 已到，存储层不再发出新调用",
                    failed_layer="storage",
                )
                return

            attempt_no = run.s_attempts + 1
            will_charge = attempt_no >= 2
            if will_charge and run.quota_left <= 0:
                self._deny_retry_quota(run, "storage", attempt_no)
                return

            # Slot acquisition happens BEFORE the dispatch: a rejected / timed
            # out acquire is not a storage call, so it neither increments
            # storage_attempts nor charges quota.
            wait_budget = (
                min(cfg.slot_wait_ms, remaining_ms)
                if cfg.slot_full_policy == "wait"
                else 0.0
            )
            try:
                token = await pool.acquire(cfg.slot_full_policy, wait_budget)
            except SlotCongested as exc:
                self._event(run, "storage", "slot_congested", attempt_no,
                            detail=str(exc))
                self._finalize(
                    run, "failed", REASON_CONGESTED,
                    f"存储并发名额暂满（上限 {pool.max}），按 congest 策略立即报拥塞；"
                    "本次未发出存储调用",
                    failed_layer="storage",
                )
                return
            except SlotWaitTimeout as exc:
                self._event(run, "storage", "slot_wait_timeout", attempt_no,
                            detail=str(exc))
                self._finalize(
                    run, "failed", REASON_SLOT_WAIT,
                    f"存储并发名额暂满，在 {wait_budget:.0f}ms 等待时限内未取得名额",
                    failed_layer="storage",
                )
                return

            self._event(
                run, "storage", "slot_acquire", attempt_no,
                detail=f"已取得存储名额（占用 {pool.in_use}/{pool.max}）",
            )

            # The call is now actually dispatched -> count and charge.
            run.s_attempts = attempt_no
            charged = 0
            if will_charge:
                run.quota_left -= 1
                run.quota_charged += 1
                charged = 1
                self.metrics.quota_charged += 1
            self.metrics.storage_dispatches += 1

            script = cfg.storage_script_for(run.job)
            attempt_index = attempt_no - 1
            spec = resolve_attempt(
                script,
                seed=run.seed,
                tile_position=run.tile_position,
                layer=SEED_LAYER_STORAGE,
                attempt_index=attempt_index,
            )
            call_rng = coordinate_rng(
                run.seed, run.tile_position, SEED_LAYER_STORAGE, attempt_index
            )
            corr = AttemptCorrelation(
                batch_id=run.batch_id,
                seed=run.seed,
                tile_position=run.tile_position,
                tile_id=run.job.tile_id,
            )
            self._event(
                run, "storage", "dispatch", attempt_no, charged=charged,
                detail=f"对象存储第 {attempt_no} 次读取 {run.job.storage_key()}"
                       f"{'（扣共享额度 1）' if charged else '（首次，不扣额度）'}"
                       f"；本层超时上限 {cfg.storage_timeout_ms:.0f}ms"
                       f"；脚本采用延时 {spec.delay_ms:.2f}ms、类型 {spec.outcome}"
                       f"（坐标 pos={run.tile_position} attempt={attempt_no} seed={run.seed}）",
                delay_ms=spec.delay_ms,
                outcome=spec.outcome,
            )

            budget_ms = min(cfg.storage_timeout_ms, remaining_ms)
            race = await self._race_attempt(
                lambda: self.storage_layer.invoke(
                    run.job, script, attempt_index, call_rng, corr
                ),
                budget_ms,
            )

            if race.timed_out:
                run.last_failure_reason = REASON_STORAGE_TIMEOUT
                self._event(run, "storage", "attempt_timeout", attempt_no,
                            detail=f"存储在 {budget_ms:.0f}ms 内未应答；调用继续在后台执行，"
                                   "名额保留到调用真正结束才归还")
                # The decisive case: release the slot from the real end
                # callback and record the late answer; do NOT release now.
                self._wire_storage_settle(run, race.task, token, attempt_no)
                continue

            # The race completed within the timeout -> the call has really
            # ended, so returning the slot now is correct (release is
            # idempotent; the settle callback is not attached in this path).
            token.release()

            if race.error is None:
                payload = race.value.payload
                run.tile_data = payload
                self._event(run, "storage", "attempt_ok", attempt_no,
                            detail=f"存储读取成功 key={payload.get('key')} "
                                   f"etag={payload.get('etag')} bytes={payload.get('bytes')}")
                self._finalize(
                    run, "ok", None,
                    f"瓦片 {run.job.storage_key()} 查询成功",
                    tile_data=payload,
                )
                return

            if isinstance(race.error, LayerPermanentError):
                self._event(run, "storage", "attempt_permanent_error", attempt_no,
                            detail=str(race.error))
                self._finalize(
                    run, "failed", REASON_STORAGE_PERMANENT,
                    f"对象存储返回不可重试错误：{race.error}",
                    failed_layer="storage",
                )
                return

            if isinstance(race.error, LayerTimeoutError):
                run.last_failure_reason = REASON_STORAGE_TIMEOUT
                self._event(run, "storage", "attempt_timeout", attempt_no,
                            detail=str(race.error))
            elif isinstance(race.error, LayerTransientError):
                run.last_failure_reason = REASON_STORAGE_TRANSIENT
                self._event(run, "storage", "attempt_error", attempt_no,
                            detail=f"{REASON_STORAGE_TRANSIENT}: {race.error}")
            else:
                run.last_failure_reason = REASON_STORAGE_INTERNAL
                self._event(run, "storage", "attempt_error", attempt_no,
                            detail=f"{REASON_STORAGE_INTERNAL}: {race.error}")
            # transient / timeout-style layer error -> retry loop

    # ------------------------------------------------------------- helpers
    def _deny_retry_quota(self, run: _Run, layer: str, attempt_no: int) -> None:
        """Handle a retry dispatch that has no shared quota token.

        If the configured quota was zero from the start (nothing was ever
        charged), the tile's primary reason stays the last concrete layer
        failure (e.g. ``storage_timeout``); the quota stop is exposed via
        ``retry_blocked_reason`` and the timeline.  If tokens were already
        consumed by earlier retries, the terminal reason is
        ``retry_quota_exhausted`` -- the shared budget itself is the limiting
        factor the operator should tune.
        """
        cfg = run.cfg
        layer_label = "查询服务层" if layer == "query" else "对象存储层"
        run.retry_blocked_reason = REASON_QUOTA_EXHAUSTED
        self._event(
            run, "quota", "retry_denied", attempt_no,
            detail=f"{layer_label}第 {attempt_no} 次发出需要共享额度，但余额为 0"
                   f"（已扣 {run.quota_charged}/{cfg.retry_quota}）",
        )
        if run.quota_charged > 0 and run.last_failure_reason is not None:
            self._finalize(
                run, "failed", REASON_QUOTA_EXHAUSTED,
                f"{layer_label}第 {attempt_no} 次发出属于重试，但同一笔请求的"
                f"共享重试额度（{cfg.retry_quota}）已被两层此前的重试扣完；"
                f"最后一次层错误为 {run.last_failure_reason}",
                failed_layer=layer,
            )
        else:
            primary = run.last_failure_reason or REASON_QUOTA_EXHAUSTED
            self._finalize(
                run, "failed", primary,
                f"共享重试额度为 {cfg.retry_quota}，{layer_label}第 {attempt_no} 次"
                f"发出（重试）不被允许；最后一次尝试原因：{primary}",
                failed_layer=layer,
            )

    def _remaining_ms(self, run: _Run) -> float:
        return (run.deadline - run.loop.time()) * 1000.0

    def _event(
        self,
        run: _Run,
        phase: str,
        kind: str,
        attempt: int | None,
        *,
        charged: int = 0,
        detail: str = "",
        delay_ms: float | None = None,
        outcome: str | None = None,
    ) -> dict[str, Any]:
        event = {
            "t_ms": round((run.loop.time() - run.start) * 1000.0, 2),
            "phase": phase,
            "kind": kind,
            "attempt": attempt,
            "charged": charged,
            "detail": detail,
        }
        if delay_ms is not None:
            event["delay_ms"] = round(float(delay_ms), 4)
        if outcome is not None:
            event["outcome"] = outcome
        run.events.append(event)
        return event

    async def _race_attempt(
        self, coro_factory: Any, timeout_ms: float
    ) -> "_RaceOutcome":
        """Run one attempt and race it against a timeout.

        On timeout the underlying task is **not** cancelled: it is detached
        and kept in ``self._background`` until it truly finishes.  This is the
        mechanism that lets slow storage calls outlive the caller's timeout
        while slot accounting stays tied to real completion.
        """
        timeout_s = max(0.0001, float(timeout_ms) / 1000.0)
        task = asyncio.create_task(coro_factory())
        self._background.add(task)
        task.add_done_callback(self._background.discard)

        done, _pending = await asyncio.wait({task}, timeout=timeout_s)
        if task in done:
            if task.cancelled():
                return _RaceOutcome(timed_out=False, task=task,
                                    error=asyncio.CancelledError())
            exc = task.exception()
            if exc is not None:
                return _RaceOutcome(timed_out=False, task=task, error=exc)
            return _RaceOutcome(timed_out=False, task=task, value=task.result())
        return _RaceOutcome(timed_out=True, task=task)

    def _classify_error(self, race: "_RaceOutcome") -> tuple[str, str]:
        err = race.error
        if isinstance(err, LayerTimeoutError):
            return "timeout", str(err)
        if isinstance(err, LayerPermanentError):
            return "permanent_error", str(err)
        if isinstance(err, LayerTransientError):
            return "transient_error", str(err)
        return "internal_error", f"{type(err).__name__}: {err}"

    def _watch_late(
        self, run: _Run, task: asyncio.Task[Any], phase: str, attempt_no: int
    ) -> None:
        def _on_done(t: asyncio.Task[Any]) -> None:
            try:
                if t.cancelled():
                    outcome = "cancelled"
                elif t.exception() is not None:
                    outcome = f"error:{type(t.exception()).__name__}"
                else:
                    outcome = "ok"
                run.late_responses += 1
                event = {
                    "t_ms": round((run.loop.time() - run.start) * 1000.0, 2),
                    "phase": phase,
                    "kind": "late_response",
                    "attempt": attempt_no,
                    "charged": 0,
                    "detail": f"第 {attempt_no} 次{phase}调用在调用真正结束后才返回"
                              f"（最终状态 {outcome}）；迟到应答只记录，不改变已定结果",
                }
                self.metrics.record_late(phase, event)
            except Exception:  # noqa: BLE001 - observability callback must not raise
                pass

        task.add_done_callback(_on_done)

    def _wire_storage_settle(
        self,
        run: _Run,
        task: asyncio.Task[Any],
        token: Any,
        attempt_no: int,
    ) -> None:
        def _on_done(t: asyncio.Task[Any]) -> None:
            # The storage call has really ended -> the slot may return.
            token.release()
            try:
                if t.cancelled():
                    outcome = "cancelled"
                elif t.exception() is not None:
                    outcome = f"error:{type(t.exception()).__name__}"
                else:
                    outcome = "ok"
                run.late_responses += 1
                event = {
                    "t_ms": round((run.loop.time() - run.start) * 1000.0, 2),
                    "phase": "storage",
                    "kind": "late_response",
                    "attempt": attempt_no,
                    "charged": 0,
                    "detail": f"存储第 {attempt_no} 次调用实际结束（最终状态 {outcome}），"
                              "名额已归还；迟到应答不改已定结果",
                }
                self.metrics.record_late("storage", event)
            except Exception:  # noqa: BLE001
                pass

        task.add_done_callback(_on_done)

    def _finalize(
        self,
        run: _Run,
        status: str,
        reason: str | None,
        message: str,
        *,
        failed_layer: str | None = None,
        tile_data: dict[str, Any] | None = None,
    ) -> dict[str, Any]:
        if run.finalized and run.result is not None:
            return run.result
        run.finalized = True
        if tile_data is not None:
            run.tile_data = tile_data
        elapsed_ms = (run.loop.time() - run.start) * 1000.0
        self._event(
            run, "system", "finalize",
            max(run.q_attempts, run.s_attempts) or None,
            detail=f"结果={status} reason={reason or '-'} "
                   f"query_attempts={run.q_attempts} storage_attempts={run.s_attempts} "
                   f"quota_charged={run.quota_charged}",
        )
        job = run.job
        run.result = {
            "tile_id": job.tile_id,
            "tile": {
                "z": job.z,
                "x": job.x,
                "y": job.y,
                "key": job.storage_key(),
            },
            "status": status,
            "reason": reason,
            "failed_layer": failed_layer,
            "message": message,
            "query_attempts": run.q_attempts,
            "storage_attempts": run.s_attempts,
            "quota_limit": run.cfg.retry_quota,
            "quota_charged": run.quota_charged,
            "quota_remaining": run.quota_left,
            "retry_blocked_reason": run.retry_blocked_reason,
            "elapsed_ms": round(elapsed_ms, 2),
            "deadline_ms": run.cfg.deadline_ms,
            "late_responses": run.late_responses,
            "tile_data": run.tile_data if status == "ok" else None,
            "events": list(run.events),
        }
        return run.result


@dataclass
class _RaceOutcome:
    timed_out: bool
    task: asyncio.Task[Any]
    error: BaseException | None = None
    value: Any = None
