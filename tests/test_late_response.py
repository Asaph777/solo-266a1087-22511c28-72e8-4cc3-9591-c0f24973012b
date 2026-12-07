"""Self-tests for late responses and real slot release.

These tests run the engine inside one event loop and wait for detached
attempt tasks to finish, so they can observe the exact invariant: the slot is
held until the storage call *really* ends, and the late answer never rewrites
the finalized tile result.
"""

import asyncio

from _util import make_config, tile
from app.common.faults import FaultScript
from app.drill.engine import DrillEngine
from app.drill.metrics import DrillMetrics


async def _wait_until(predicate, timeout: float = 2.0, interval: float = 0.01):
    deadline = asyncio.get_running_loop().time() + timeout
    while asyncio.get_running_loop().time() < deadline:
        if predicate():
            return True
        await asyncio.sleep(interval)
    return predicate()


def test_late_slow_storage_holds_slot_until_real_end_and_keeps_result():
    async def scenario():
        metrics = DrillMetrics()
        engine = DrillEngine(metrics=metrics)
        cfg = make_config(
            storage_concurrency=1,
            retry_quota=0,
            storage_timeout_ms=60,
            deadline_ms=3000,
            slot_full_policy="wait",
            slot_wait_ms=100,
            storage_fault=FaultScript(delay_ms=250),
        )
        report = await engine.run_batch(cfg, [tile("late-ok", key="late/ok")])
        r = report["results"][0]
        pool = engine.last_pool

        # Caller-side timeout already decided the result...
        assert r["status"] == "failed"
        assert r["reason"] == "storage_timeout"
        assert r["storage_attempts"] == 1
        assert r["query_attempts"] == 1
        assert r["late_responses"] == 0  # the real call has not ended yet

        # ...and the slot is still occupied by the in-flight call.
        assert pool.in_use == 1
        assert metrics.storage_slots_in_use == 1
        assert report["pool_in_use_at_return"] == 1

        # Wait for the actual slow call to finish (it succeeds after 250ms).
        released = await _wait_until(lambda: pool.in_use == 0)
        assert released, "storage slot was not released after the real call ended"

        assert pool.total_acquired == 1
        assert metrics.late_storage_responses == 1
        assert metrics.storage_slots_in_use == 0

        # The frozen result is unchanged by the late successful answer.
        assert r["status"] == "failed"
        assert r["reason"] == "storage_timeout"
        assert r["storage_attempts"] == 1
        assert r["tile_data"] is None
        late_events = [e for e in metrics.late_events if e["phase"] == "storage"]
        assert len(late_events) == 1
        assert "ok" in late_events[0]["detail"]
        return r

    r = asyncio.run(scenario())
    assert r["reason"] == "storage_timeout"


def test_late_error_response_also_does_not_change_decision():
    async def scenario():
        metrics = DrillMetrics()
        engine = DrillEngine(metrics=metrics)
        from app.common.faults import FaultScript

        cfg = make_config(
            storage_concurrency=1,
            retry_quota=0,
            storage_timeout_ms=50,
            deadline_ms=3000,
            storage_fault=FaultScript(delay_ms=200, fail_times=1,
                                      fail_kind="transient"),
        )
        report = await engine.run_batch(cfg, [tile("late-err", key="late/err")])
        r = report["results"][0]
        pool = engine.last_pool

        assert r["reason"] == "storage_timeout"  # decided by the race timeout
        assert pool.in_use == 1

        await _wait_until(lambda: pool.in_use == 0)
        assert metrics.late_storage_responses == 1
        # The detached call ultimately failed with a transient error; the
        # late callback records it but the result stays the timeout decision.
        ev = metrics.late_events[-1]
        assert "error:LayerTransientError" in ev["detail"]
        assert r["reason"] == "storage_timeout"
        assert r["status"] == "failed"
        return r

    r = asyncio.run(scenario())
    assert r["storage_attempts"] == 1


def test_second_tile_can_acquire_slot_after_late_call_releases():
    """cap=1, first call times out on the caller side but keeps the slot until
    its real end; a waiting second tile must only proceed after release."""

    async def scenario():
        metrics = DrillMetrics()
        engine = DrillEngine(metrics=metrics)
        from app.common.faults import FaultScript
        from app.drill.engine import TileFaultOverrides

        cfg = make_config(
            storage_concurrency=1,
            retry_quota=0,
            storage_timeout_ms=60,
            deadline_ms=5000,
            slot_full_policy="wait",
            slot_wait_ms=2000,
            # Global script makes the first tile's call slow (> timeout);
            # the second tile gets a fast per-tile override so that, once it
            # acquires the slot after the late release, it succeeds.
            storage_fault=FaultScript(delay_ms=180),
            tile_faults={
                "second": TileFaultOverrides(
                    storage=FaultScript(delay_ms=5)
                )
            },
        )
        jobs = [tile("late-first", key="k1"), tile("second", key="k2")]
        report = await engine.run_batch(cfg, jobs)
        pool = engine.last_pool

        # First tile was decided timeout (its orphan still holds the slot).
        first = report["results"][0]
        second = report["results"][1]
        assert first["reason"] == "storage_timeout"

        # The second queued on the single slot; it could only dispatch after
        # the first call really ended and released the slot.
        assert second["status"] == "ok", second["message"]
        assert second["storage_attempts"] == 1

        await _wait_until(lambda: pool.in_use == 0)
        assert pool.peak == 1  # never more than one storage call in flight
        assert metrics.late_storage_responses >= 1
        return report

    report = asyncio.run(scenario())
    assert report["ok"] == 1 and report["failed"] == 1


def test_late_query_response_is_counted_but_has_no_result_effect():
    async def scenario():
        metrics = DrillMetrics()
        engine = DrillEngine(metrics=metrics)
        from app.common.faults import FaultScript

        cfg = make_config(
            retry_quota=0,
            query_timeout_ms=50,
            deadline_ms=2000,
            query_fault=FaultScript(delay_ms=200),
        )
        report = await engine.run_batch(cfg, [tile("q-late")])
        r = report["results"][0]
        # quota=0: the first query attempt times out; the run stops with the
        # concrete query timeout and marks the quota stop separately.
        assert r["reason"] == "query_timeout"
        assert r["retry_blocked_reason"] == "retry_quota_exhausted"
        assert r["storage_attempts"] == 0

        await _wait_until(lambda: metrics.late_query_responses >= 1)
        assert metrics.late_query_responses == 1
        return r

    r = asyncio.run(scenario())
    assert r["query_attempts"] == 1
    assert r["reason"] == "query_timeout"
