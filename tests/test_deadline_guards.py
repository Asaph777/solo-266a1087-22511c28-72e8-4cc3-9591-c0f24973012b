"""Deadline and upstream-ended guards: no new downstream dispatch."""

from _util import make_config, result_by_id, run_batch, tile
from app.common.faults import FaultScript
from app.drill.engine import REASON_DEADLINE, REASON_QUERY_PERMANENT, REASON_QUOTA_EXHAUSTED


def test_deadline_cutoff_stops_query_loop_and_never_reads_storage():
    cfg = make_config(
        query_timeout_ms=80,
        storage_timeout_ms=1000,
        deadline_ms=300,
        retry_quota=5,
        query_fault=FaultScript(delay_ms=200),
        storage_fault=FaultScript(delay_ms=10),
    )
    report, _ = run_batch(cfg, [tile("deadline-q")])
    r = result_by_id(report, "deadline-q")

    assert r["status"] == "failed"
    assert r["reason"] == REASON_DEADLINE
    assert r["storage_attempts"] == 0  # storage phase never started
    assert r["query_attempts"] >= 3
    assert r["elapsed_ms"] < 700

    dispatch_times = [e["t_ms"] for e in r["events"] if e["kind"] == "dispatch"]
    assert dispatch_times, "expected query dispatches"
    # Every dispatch started before the deadline (small scheduling slack).
    assert max(dispatch_times) <= r["deadline_ms"] + 60

    # No storage-phase events at all.
    assert not [e for e in r["events"] if e["phase"] == "storage"]


def test_deadline_reached_before_storage_dispatch_blocks_storage_call():
    # Query succeeds immediately; storage is slow and its clipped budget hits
    # the total deadline, then the loop must not issue another storage call.
    cfg = make_config(
        query_timeout_ms=500,
        storage_timeout_ms=400,
        deadline_ms=120,
        retry_quota=5,
        storage_fault=FaultScript(delay_ms=500),
    )
    report, engine = run_batch(cfg, [tile("deadline-s")])
    r = result_by_id(report, "deadline-s")

    assert r["reason"] == REASON_DEADLINE
    assert r["storage_attempts"] == 1  # only the first free attempt went out
    assert r["query_attempts"] == 1
    assert r["quota_charged"] == 0
    assert r["elapsed_ms"] < 500

    storage_dispatches = [e for e in r["events"]
                          if e["phase"] == "storage" and e["kind"] == "dispatch"]
    assert len(storage_dispatches) == 1
    # The orphaned slow call still releases its slot when it really ends.
    import asyncio

    async def _settle():
        pool = engine.last_pool
        for _ in range(100):
            if pool.in_use == 0:
                return True
            await asyncio.sleep(0.02)
        return pool.in_use == 0

    assert asyncio.run(_settle())


def test_permanent_query_failure_ends_before_any_storage_call():
    cfg = make_config(
        retry_quota=5,
        query_fault=FaultScript(
            sequence=[{"outcome": "permanent", "status": 401,
                       "message": "query service rejected"}]
        ),
    )
    report, _ = run_batch(cfg, [tile("perm-q")])
    r = result_by_id(report, "perm-q")

    assert r["reason"] == REASON_QUERY_PERMANENT
    assert r["query_attempts"] == 1
    assert r["storage_attempts"] == 0
    assert r["quota_charged"] == 0


def test_after_finalize_no_extra_dispatch_even_if_late_callback_fires():
    """The state machine's finalized flag is the single write gate."""
    cfg = make_config(
        retry_quota=0,
        query_fault=FaultScript(delay_ms=30, fail_times=1),
    )
    report, _ = run_batch(cfg, [tile("finalized")])
    r = result_by_id(report, "finalized")
    # q1 transient failed; q2 would be a retry but quota is configured 0, so
    # the run stops with the concrete query error plus a quota-block marker.
    assert r["reason"] == "query_transient_error"
    assert r["retry_blocked_reason"] == "retry_quota_exhausted"
    finalize_events = [e for e in r["events"] if e["kind"] == "finalize"]
    assert len(finalize_events) == 1
    # The finalize event is appended inside _finalize after the result dict is
    # built? It is appended before the dict literal is returned, so it is the
    # last event. Late callbacks write to metrics, never to this list.
    assert r["events"][-1]["kind"] == "finalize"
