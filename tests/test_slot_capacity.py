"""Storage concurrency cap: congest vs wait policies and slot lifecycle."""

from collections import Counter

from _util import make_config, run_batch, tile
from app.common.faults import FaultScript
from app.drill.engine import DrillEngine
from app.drill.metrics import DrillMetrics


def test_congest_policy_rejects_extra_tiles_without_dispatching():
    cfg = make_config(
        batch_concurrency=4,
        storage_concurrency=1,
        retry_quota=0,
        slot_full_policy="congest",
        slot_wait_ms=0,
        storage_timeout_ms=2000,
        deadline_ms=8000,
        storage_fault=FaultScript(delay_ms=300),
    )
    jobs = [tile(f"c{i}", key=f"congest/{i}") for i in range(4)]
    report, engine = run_batch(cfg, jobs)

    assert report["ok"] == 1
    assert report["failed"] == 3
    counts = Counter(r["reason"] for r in report["results"])
    assert counts["storage_congested"] == 3
    assert sum(r["storage_attempts"] for r in report["results"]) == 1
    assert report["pool_peak_in_use"] == 1
    assert engine.last_pool.total_rejected == 3
    # Rejected acquisitions never counted as storage dispatches / charges.
    for r in report["results"]:
        if r["reason"] == "storage_congested":
            assert r["storage_attempts"] == 0
            assert r["quota_charged"] == 0


def test_wait_policy_serializes_within_deadline_and_all_succeed():
    cfg = make_config(
        batch_concurrency=3,
        storage_concurrency=1,
        retry_quota=0,
        slot_full_policy="wait",
        slot_wait_ms=3000,
        storage_timeout_ms=2000,
        deadline_ms=8000,
        storage_fault=FaultScript(delay_ms=120),
    )
    jobs = [tile(f"q{i}", key=f"queue/{i}") for i in range(3)]
    report, engine = run_batch(cfg, jobs)

    assert report["ok"] == 3 and report["failed"] == 0
    assert report["pool_peak_in_use"] == 1
    assert engine.last_pool.total_acquired == 3
    # Strict serialization: three 120ms reads cannot finish much faster than
    # 360ms wall clock for the batch.
    assert report["elapsed_ms"] >= 300
    for r in report["results"]:
        assert r["storage_attempts"] == 1
        assert r["status"] == "ok"


def test_wait_policy_times_out_when_slot_held_longer_than_budget():
    cfg = make_config(
        batch_concurrency=2,
        storage_concurrency=1,
        retry_quota=0,
        slot_full_policy="wait",
        slot_wait_ms=80,
        storage_timeout_ms=2000,
        deadline_ms=5000,
        storage_fault=FaultScript(delay_ms=400),
    )
    jobs = [tile("holder", key="hold"), tile("waiter", key="wait")]
    report, engine = run_batch(cfg, jobs)

    assert report["ok"] == 1 and report["failed"] == 1
    reasons = Counter(r["reason"] for r in report["results"])
    assert reasons[None] == 1  # the slot holder succeeded
    assert reasons["storage_slot_wait_timeout"] == 1
    assert engine.last_pool.total_wait_timeouts == 1
    waiter = next(r for r in report["results"] if r["reason"] == "storage_slot_wait_timeout")
    assert waiter["storage_attempts"] == 0  # never dispatched


def test_capacity_two_allows_two_concurrent_and_peak_is_two():
    cfg = make_config(
        batch_concurrency=4,
        storage_concurrency=2,
        retry_quota=0,
        slot_full_policy="congest",
        storage_fault=FaultScript(delay_ms=150),
    )
    jobs = [tile(f"p{i}", key=f"cap2/{i}") for i in range(4)]
    report, engine = run_batch(cfg, jobs)

    # With congest and cap 2, exactly two win slots; the other two reject.
    assert report["ok"] == 2
    assert report["failed"] == 2
    assert report["pool_peak_in_use"] == 2
    assert sum(r["storage_attempts"] for r in report["results"]) == 2


def test_slot_gauge_returns_to_zero_after_batch_without_orphans():
    metrics = DrillMetrics()
    engine = DrillEngine(metrics=metrics)
    cfg = make_config(storage_concurrency=2,
                      storage_fault=FaultScript(delay_ms=5))
    report, _ = run_batch(cfg, [tile("a"), tile("b"), tile("c")], engine=engine)
    assert report["ok"] == 3
    assert metrics.storage_slots_in_use == 0
    assert engine.last_pool.in_use == 0
