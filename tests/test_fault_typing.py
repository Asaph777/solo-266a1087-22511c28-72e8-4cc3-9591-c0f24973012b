"""Fault classification follows the script type, not the HTTP status.

When the storage driver moved to HTTP it classified responses purely by
``status_code`` (404/410 -> permanent, everything else -> transient).  The
injected scripts can deliberately decouple the simulated fault type from the
HTTP status -- the headline regression was a *permanent* script fault using
the default ``error_status=503``: the driver turned it into a retryable
transient, the engine retried, and the batch even succeeded on the next
attempt.

The storage service echoes the resolved script outcome
(``X-Fault-Outcome`` / ``fault_outcome``); ``HttpStorageBackend`` raises the
matching layer error from that authoritative type.  These tests pin every
direction of the mismatch matrix plus the drill-timeout adjudication.
"""

from __future__ import annotations

import asyncio

import httpx

from _util import make_config, run_batch, tile
from app.common.faults import FaultScript
from app.drill.engine import (
    REASON_DEADLINE,
    REASON_QUERY_PERMANENT,
    REASON_STORAGE_PERMANENT,
    REASON_STORAGE_TIMEOUT,
    DrillEngine,
)
from app.drill.layers import HttpStorageBackend, TileJob
from app.drill.metrics import DrillMetrics
from app.storage_service.main import app as storage_app

TYPING_SEED = 424242


async def _http_engine():
    transport = httpx.ASGITransport(app=storage_app)
    client = httpx.AsyncClient(
        transport=transport, base_url="http://storage-sim:8001", timeout=None
    )
    backend = HttpStorageBackend(client, "http://storage-sim:8001")
    engine = DrillEngine(storage_layer=backend, metrics=DrillMetrics())
    return client, engine


def test_permanent_script_with_default_503_is_terminal_over_http():
    async def scenario():
        client, engine = await _http_engine()
        try:
            cfg = make_config(
                seed=TYPING_SEED,
                retry_quota=3,
                storage_concurrency=4,
                storage_timeout_ms=2000,
                deadline_ms=8000,
                # fail_kind=permanent keeps error_status at its 503 default.
                storage_fault=FaultScript.from_dict(
                    {"fail_times": 1, "fail_kind": "permanent"}
                ),
            )
            report = await engine.run_batch(
                cfg, [TileJob(tile_id="perm-503", key="typing/perm-503")]
            )
            log_resp = await client.get(
                "/control/attempts",
                params={"batch_id": report["batch_id"]},
            )
            records = log_resp.json()["attempts"]
            return report, records
        finally:
            await client.aclose()

    report, records = asyncio.run(scenario())
    r = report["results"][0]
    assert r["status"] == "failed"
    assert r["reason"] == REASON_STORAGE_PERMANENT, r["message"]
    assert r["failed_layer"] == "storage"
    assert r["storage_attempts"] == 1  # never retried
    assert r["query_attempts"] == 1
    assert r["quota_charged"] == 0
    assert any(e["kind"] == "attempt_permanent_error" for e in r["events"])

    # The storage-side record must show the script type won over HTTP 503.
    assert len(records) == 1
    assert records[0]["script_outcome"] == "permanent"
    assert records[0]["http_status"] == 503


def test_permanent_sequence_masked_as_http_200_still_terminal():
    async def scenario():
        client, engine = await _http_engine()
        try:
            cfg = make_config(
                seed=TYPING_SEED + 1,
                retry_quota=5,
                storage_timeout_ms=2000,
                storage_fault=FaultScript(sequence=[
                    {"outcome": "permanent", "status": 200,
                     "message": "permanent but served as 200"}
                ]),
            )
            return await engine.run_batch(
                cfg, [TileJob(tile_id="perm-200", key="typing/perm-200")]
            )
        finally:
            await client.aclose()

    report = asyncio.run(scenario())
    r = report["results"][0]
    assert r["status"] == "failed"
    assert r["reason"] == REASON_STORAGE_PERMANENT, r["message"]
    assert r["storage_attempts"] == 1
    assert r["quota_charged"] == 0


def test_transient_script_masked_as_404_is_retried_and_recovers():
    async def scenario():
        client, engine = await _http_engine()
        try:
            cfg = make_config(
                seed=TYPING_SEED + 2,
                retry_quota=1,
                storage_concurrency=1,
                storage_timeout_ms=2000,
                storage_fault=FaultScript(sequence=[
                    {"outcome": "transient", "status": 404,
                     "message": "temporary but status looks like missing"},
                    {"outcome": "ok", "delay_ms": 1},
                ]),
            )
            report = await engine.run_batch(
                cfg, [TileJob(tile_id="trans-404", key="typing/trans-404")]
            )
            return report, client
        finally:
            await client.aclose()

    report, _client = asyncio.run(scenario())
    r = report["results"][0]
    assert r["status"] == "ok", r["message"]
    assert r["storage_attempts"] == 2  # the 404-masked transient was retried
    assert r["quota_charged"] == 1
    kinds = [e["kind"] for e in r["events"] if e["phase"] == "storage"]
    assert "attempt_error" in kinds and "attempt_ok" in kinds


def test_scripted_timeout_returned_on_time_is_timeout_fault_and_retryable():
    # quota=0: the quick scripted timeout is classified storage_timeout and
    # the quota marker explains why no retry was sent.
    cfg = make_config(
        seed=TYPING_SEED + 3,
        retry_quota=0,
        storage_timeout_ms=2000,  # the 1ms scripted timeout returns ON TIME
        deadline_ms=5000,
        storage_fault=FaultScript(sequence=[
            {"outcome": "timeout", "delay_ms": 1, "status": 503}
        ]),
    )
    report, _engine = run_batch(
        cfg, [tile("timeout-script", key="typing/timeout-script")]
    )
    r = report["results"][0]
    assert r["reason"] == REASON_STORAGE_TIMEOUT
    assert r["storage_attempts"] == 1
    assert r["retry_blocked_reason"] == "retry_quota_exhausted"

    # quota=1 with a recovering second sequence entry -> retry succeeds.
    cfg2 = make_config(
        seed=TYPING_SEED + 4,
        retry_quota=1,
        storage_timeout_ms=2000,
        storage_fault=FaultScript(sequence=[
            {"outcome": "timeout", "delay_ms": 1, "status": 504},
            {"outcome": "ok", "delay_ms": 1},
        ]),
    )
    report2, _ = run_batch(cfg2, [tile("timeout-retry", key="typing/timeout-retry")])
    r2 = report2["results"][0]
    assert r2["status"] == "ok", r2["message"]
    assert r2["reason"] is None
    assert r2["storage_attempts"] == 2
    assert r2["quota_charged"] == 1


def test_query_layer_permanent_masked_as_503_terminates_without_storage():
    cfg = make_config(
        retry_quota=5,
        query_fault=FaultScript(sequence=[
            {"outcome": "permanent", "status": 503,
             "message": "query permanent disguised as 503"}
        ]),
        storage_fault=FaultScript(delay_ms=1),
    )
    report, _ = run_batch(cfg, [tile("query-perm-503")])
    r = report["results"][0]
    assert r["reason"] == REASON_QUERY_PERMANENT
    assert r["failed_layer"] == "query"
    assert r["query_attempts"] == 1
    assert r["storage_attempts"] == 0
    assert r["quota_charged"] == 0


def test_http_deadline_clips_attempt_budget_and_orphan_settles_slot():
    """The race budget is min(layer timeout, remaining total deadline); the
    deadline guard adjudicates the terminal reason, while the detached HTTP
    call still releases its slot only when it really ends."""

    async def scenario():
        metrics = DrillMetrics()
        client, engine = await _http_engine()
        engine.metrics = metrics
        try:
            cfg = make_config(
                seed=TYPING_SEED + 5,
                retry_quota=5,
                storage_concurrency=1,
                slot_full_policy="wait",
                slot_wait_ms=100,
                query_timeout_ms=500,
                storage_timeout_ms=400,
                deadline_ms=150,
                storage_fault=FaultScript(delay_ms=500),
            )
            report = await engine.run_batch(
                cfg, [TileJob(tile_id="deadline-http", key="typing/deadline")]
            )
            r = report["results"][0]
            assert r["reason"] == REASON_DEADLINE
            assert r["storage_attempts"] == 1
            assert engine.last_pool.in_use == 1  # orphan still running

            for _ in range(150):
                if engine.last_pool.in_use == 0:
                    break
                await asyncio.sleep(0.02)
            assert engine.last_pool.in_use == 0
            assert metrics.late_storage_responses == 1
            return r
        finally:
            await client.aclose()

    r = asyncio.run(scenario())
    assert r["reason"] == REASON_DEADLINE
