"""Shared retry-quota accounting across the two layers.

The contract under test: one quota per tile; the first dispatch of each
layer is free; every later dispatch at EITHER layer spends exactly one token
from the same pool, charged before the dispatch is sent.
"""

from collections import Counter

from _util import make_config, result_by_id, run_batch, script, tile

from app.drill.engine import (
    REASON_QUOTA_EXHAUSTED,
)


def test_healthy_batch_uses_no_quota_and_reads_storage_once_each():
    cfg = make_config(storage_fault=script(delay_ms=1))
    jobs = [tile("a", z=10, x=1, y=2), tile("b", key="bucket/obj")]
    report, _ = run_batch(cfg, jobs)

    assert report["ok"] == 2 and report["failed"] == 0
    for r in report["results"]:
        assert r["status"] == "ok"
        assert r["query_attempts"] == 1
        assert r["storage_attempts"] == 1
        assert r["quota_charged"] == 0
        assert r["quota_remaining"] == 3
        assert r["tile_data"] is not None
        # Every successful tile really came from the storage layer payload.
        assert r["tile_data"]["layer"] == "object-storage"


def test_shared_quota_two_each_layer_retries_once_and_succeeds():
    cfg = make_config(
        retry_quota=2,
        storage_concurrency=1,
        query_fault=script(delay_ms=2, fail_times=1, fail_kind="transient"),
        storage_fault=script(delay_ms=2, fail_times=1, fail_kind="transient"),
    )
    report, _ = run_batch(cfg, [tile("shared-split")])
    r = result_by_id(report, "shared-split")

    assert r["status"] == "ok", r["message"]
    assert r["query_attempts"] == 2
    assert r["storage_attempts"] == 2
    assert r["quota_charged"] == 2
    assert r["quota_remaining"] == 0


def test_shared_quota_starved_by_query_retry_blocks_storage_retry():
    cfg = make_config(
        retry_quota=1,
        query_fault=script(delay_ms=2, fail_times=1),
        storage_fault=script(delay_ms=2, fail_times=1),
    )
    report, _ = run_batch(cfg, [tile("shared-starved")])
    r = result_by_id(report, "shared-starved")

    assert r["status"] == "failed"
    assert r["reason"] == REASON_QUOTA_EXHAUSTED
    assert r["failed_layer"] == "storage"
    assert r["query_attempts"] == 2          # q1 free, q2 spent the only token
    assert r["storage_attempts"] == 1       # s1 free failed; s2 never sent
    assert r["quota_charged"] == 1
    assert r["quota_remaining"] == 0

    # The timeline must show the storage retry being denied before dispatch.
    kinds = [(e["phase"], e["kind"], e["attempt"]) for e in r["events"]]
    assert ("storage", "dispatch", 1) in kinds
    assert ("quota", "retry_denied", 2) in kinds
    assert ("storage", "dispatch", 2) not in kinds


def test_quota_zero_blocks_any_second_dispatch_at_query_layer():
    cfg = make_config(
        retry_quota=0,
        query_fault=script(delay_ms=2, fail_times=1),
    )
    report, _ = run_batch(cfg, [tile("q-only")])
    r = result_by_id(report, "q-only")

    # With a configured zero budget the tile's primary reason is the last
    # concrete layer failure; the quota stop is carried separately.
    assert r["status"] == "failed"
    assert r["reason"] == "query_transient_error"
    assert r["retry_blocked_reason"] == REASON_QUOTA_EXHAUSTED
    assert r["failed_layer"] == "query"
    assert r["query_attempts"] == 1
    assert r["storage_attempts"] == 0
    assert r["quota_charged"] == 0
    assert any(e["kind"] == "retry_denied" for e in r["events"])


def test_quota_is_shared_pool_not_per_layer_budget():
    # quota=2 entirely consumed by TWO query retries; storage gets no retries
    # even though its first attempt also fails.
    cfg = make_config(
        retry_quota=2,
        query_fault=script(
            sequence=[
                {"outcome": "transient", "delay_ms": 1},
                {"outcome": "transient", "delay_ms": 1},
                {"outcome": "ok", "delay_ms": 1},
            ]
        ),
        storage_fault=script(fail_times=1, delay_ms=1),
    )
    report, _ = run_batch(cfg, [tile("q-heavy")])
    r = result_by_id(report, "q-heavy")

    assert r["status"] == "failed"
    assert r["reason"] == REASON_QUOTA_EXHAUSTED
    assert r["failed_layer"] == "storage"
    assert r["query_attempts"] == 3      # q1 free + q2,q3 charged (2 tokens)
    assert r["storage_attempts"] == 1     # s1 failed, s2 denied
    assert r["quota_charged"] == 2


def test_charge_invariant_holds_under_randomized_configs():
    import random

    rng = random.Random(20261207)
    for case in range(40):
        quota = rng.randint(0, 4)
        q_fail = rng.randint(0, 3)
        s_fail = rng.randint(0, 3)
        cfg = make_config(
            retry_quota=quota,
            query_timeout_ms=300,
            storage_timeout_ms=300,
            deadline_ms=4000,
            query_fault=script(delay_ms=rng.choice([0, 1, 20]), fail_times=q_fail),
            storage_fault=script(delay_ms=rng.choice([0, 1, 20]), fail_times=s_fail),
        )
        jobs = [tile(f"r{case}-{i}") for i in range(rng.randint(1, 4))]
        report, _ = run_batch(cfg, jobs)

        for r in report["results"]:
            # Every sent 2nd+ dispatch at either layer charged exactly one.
            expected_charged = max(0, r["query_attempts"] - 1) + max(
                0, r["storage_attempts"] - 1
            )
            assert r["quota_charged"] == expected_charged, (case, r)
            assert r["quota_charged"] <= quota
            assert r["quota_remaining"] == quota - r["quota_charged"]
            # Attempt counts can never exceed the free baseline + quota.
            assert r["query_attempts"] <= 1 + quota
            assert r["storage_attempts"] <= 1 + quota


def test_batch_aggregates_reasons_for_operator_tuning():
    cfg = make_config(
        retry_quota=0,
        storage_fault=script(
            sequence=[{"outcome": "permanent", "status": 404, "message": "missing"}]
        ),
    )
    report, _ = run_batch(cfg, [tile("p1"), tile("p2"), tile("p3")])
    counts = Counter(r["reason"] for r in report["results"])
    assert counts["storage_permanent_error"] == 3
    assert report["failed"] == 3
