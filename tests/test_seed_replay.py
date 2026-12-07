"""Order-independent seeded replay and the storage attempt log.

Regression coverage for the HTTP-switch replay defect:

* After the storage layer moved to HTTP, storage-sim resolved jitter with its
  own entropy-seeded RNG while the drill shared one RNG across every
  concurrent tile, so a fixed ``seed`` no longer reproduced injected delays
  and the delay bound to a tile depended on scheduling order.
* The fixed contract is coordinate-keyed resolution: a script attempt's delay
  is a pure function of ``(batch seed, tile position in the request tiles,
  layer, 0-based attempt ordinal)``.  Replaying the same inputs+seed with
  different concurrency / slot capacity must yield the same per-coordinate
  delays in the drill events and in the storage service's executed-attempt
  log (``GET /control/attempts``).
* The storage direct interface must keep accepting the original
  ``FaultScript`` JSON sequence (header or POST body).
"""

from __future__ import annotations

import asyncio
import base64
import json

import httpx
from fastapi.testclient import TestClient

from _util import make_config, run_batch_async, tile
from app.common.faults import (
    SEED_LAYER_STORAGE,
    FaultScript,
    coordinate_rng,
    coordinate_seed_key,
    resolve_attempt,
)
from app.drill.engine import DrillEngine
from app.drill.layers import HttpStorageBackend, TileJob
from app.drill.metrics import DrillMetrics
from app.storage_service.main import app as storage_app


UNIQUE_SEED = 918273645


# ---------------------------------------------------------------------------
# Pure resolution contract
# ---------------------------------------------------------------------------

def test_coordinate_resolution_is_a_stable_pure_function():
    script = FaultScript(delay_ms=10, jitter_ms=40)
    first = resolve_attempt(
        script, seed=UNIQUE_SEED, tile_position=2,
        layer=SEED_LAYER_STORAGE, attempt_index=0,
    )
    second = resolve_attempt(
        script, seed=UNIQUE_SEED, tile_position=2,
        layer=SEED_LAYER_STORAGE, attempt_index=0,
    )
    assert first.delay_ms == second.delay_ms
    assert 10.0 <= first.delay_ms < 50.0
    # It matches a direct resolution through the documented coordinate RNG.
    expected = script.attempt(
        0, coordinate_rng(UNIQUE_SEED, 2, SEED_LAYER_STORAGE, 0)
    )
    assert first.delay_ms == expected.delay_ms

    # Different coordinates must (over a range) draw different jitter; this
    # guards against a key that accidentally collapses every tile/attempt.
    delays = {
        resolve_attempt(
            script, seed=UNIQUE_SEED, tile_position=pos,
            layer=SEED_LAYER_STORAGE, attempt_index=0,
        ).delay_ms
        for pos in range(8)
    }
    assert len(delays) >= 6  # jitter draws are spread, not constant


def test_coordinate_key_changes_with_each_identity_component():
    keys = {
        coordinate_seed_key(1, 0, "storage", 0),
        coordinate_seed_key(2, 0, "storage", 0),
        coordinate_seed_key(1, 1, "storage", 0),
        coordinate_seed_key(1, 0, "query", 0),
        coordinate_seed_key(1, 0, "storage", 1),
    }
    assert len(keys) == 5
    # Different seeds give independent RNG streams.
    assert coordinate_rng(1, 0, "storage", 0).random() != \
        coordinate_rng(2, 0, "storage", 0).random()


# ---------------------------------------------------------------------------
# In-process backend: replay under different concurrency ordering
# ---------------------------------------------------------------------------

def _storage_dispatch_map(report: dict) -> dict[int, list[tuple[int, float, str | None]]]:
    """tile position -> [(1-based attempt no, resolved delay ms, outcome)]."""
    mapping: dict[int, list[tuple[int, float, str | None]]] = {}
    for pos, result in enumerate(report["results"]):
        rows = []
        for event in result["events"]:
            if event["phase"] == "storage" and event["kind"] == "dispatch":
                rows.append((
                    event["attempt"],
                    event.get("delay_ms"),
                    event.get("outcome"),
                ))
        mapping[pos] = rows
    return mapping


def test_inprocess_seeded_replay_matches_by_tile_position_across_ordering():
    jobs = [tile(f"replay-inproc-{i}", key=f"replay/inproc/{i}") for i in range(8)]
    script = FaultScript.from_dict({"delay_ms": 20, "jitter_ms": 80})

    def run(concurrency: int, cap: int) -> dict:
        cfg = make_config(
            seed=UNIQUE_SEED,
            batch_concurrency=concurrency,
            storage_concurrency=cap,
            retry_quota=0,
            storage_timeout_ms=5000,
            deadline_ms=20000,
            slot_wait_ms=10000,
            storage_fault=script,
        )
        report, _ = asyncio.run(run_batch_async(cfg, jobs))
        return report

    report_parallel = run(8, 8)
    report_serial = run(1, 1)

    map_parallel = _storage_dispatch_map(report_parallel)
    map_serial = _storage_dispatch_map(report_serial)

    assert map_parallel == map_serial
    assert len(map_parallel) == 8
    for pos, rows in map_parallel.items():
        assert len(rows) == 1  # quota=0 + healthy script -> exactly one try
        attempt_no, delay_ms, outcome = rows[0]
        assert attempt_no == 1 and outcome == "ok"
        # The event must carry the canonical coordinate resolution.
        canonical = resolve_attempt(
            script, seed=UNIQUE_SEED, tile_position=pos,
            layer=SEED_LAYER_STORAGE, attempt_index=0,
        )
        assert abs(delay_ms - round(canonical.delay_ms, 4)) < 1e-6

    # The jitter really varies per position (otherwise the replay assertion
    # could not distinguish a fixed-delay regression).
    delays = [rows[0][1] for rows in map_parallel.values()]
    assert max(delays) - min(delays) > 10


# ---------------------------------------------------------------------------
# HTTP backend + storage-sim attempt log correlation
# ---------------------------------------------------------------------------

async def _http_replay_run(client, engine, *, concurrency: int, cap: int) -> dict:
    cfg = make_config(
        seed=UNIQUE_SEED,
        batch_concurrency=concurrency,
        storage_concurrency=cap,
        retry_quota=0,
        storage_timeout_ms=5000,
        deadline_ms=20000,
        slot_wait_ms=10000,
        storage_fault=FaultScript.from_dict({"delay_ms": 20, "jitter_ms": 80}),
    )
    jobs = [TileJob(tile_id=f"replay-http-{i}", key=f"replay/http/{i}")
            for i in range(8)]
    return await engine.run_batch(cfg, jobs)


def test_http_seeded_replay_correlates_events_with_storage_attempt_log():
    async def scenario():
        transport = httpx.ASGITransport(app=storage_app)
        client = httpx.AsyncClient(
            transport=transport, base_url="http://storage-sim:8001", timeout=None
        )
        backend = HttpStorageBackend(client, "http://storage-sim:8001")
        engine = DrillEngine(storage_layer=backend, metrics=DrillMetrics())
        try:
            report_parallel = await _http_replay_run(
                client, engine, concurrency=8, cap=8
            )
            report_serial = await _http_replay_run(
                client, engine, concurrency=1, cap=1
            )

            event_parallel = _storage_dispatch_map(report_parallel)
            event_serial = _storage_dispatch_map(report_serial)
            assert event_parallel == event_serial

            log_resp = await client.get(
                "/control/attempts",
                params={"seed": UNIQUE_SEED, "limit": 1000},
            )
            assert log_resp.status_code == 200
            records = log_resp.json()["attempts"]

            by_batch: dict[str, dict[tuple[int, int], float]] = {}
            for rec in records:
                by_batch.setdefault(rec["batch_id"], {})[
                    (rec["tile_position"], rec["attempt_index"])
                ] = rec["delay_ms"]

            bid_parallel = report_parallel["batch_id"]
            bid_serial = report_serial["batch_id"]
            assert bid_parallel in by_batch and bid_serial in by_batch
            log_parallel = by_batch[bid_parallel]
            log_serial = by_batch[bid_serial]
            assert len(log_parallel) == 8 and len(log_serial) == 8
            # The storage-executed delays are identical across the two
            # concurrency orderings and match the drill's resolved events.
            assert log_parallel == log_serial
            for pos, rows in event_parallel.items():
                attempt_no, event_delay, _outcome = rows[0]
                log_delay = log_parallel[(pos, attempt_no - 1)]
                assert abs(event_delay - log_delay) < 1e-6
            return event_parallel, log_parallel
        finally:
            await client.aclose()

    event_map, log_map = asyncio.run(scenario())
    # Sanity: the correlated coordinates span real jitter values.
    assert len({d for rows in event_map.values() for _, d, _ in rows}) >= 6
    assert set(log_map.keys()) == {(pos, 0) for pos in range(8)}


def test_storage_attempt_log_records_adopted_delay_for_header_call():
    async def scenario():
        transport = httpx.ASGITransport(app=storage_app)
        client = httpx.AsyncClient(
            transport=transport, base_url="http://storage-sim:8001", timeout=None
        )
        try:
            script_b64 = base64.urlsafe_b64encode(
                json.dumps({"delay_ms": 12, "jitter_ms": 8}).encode()
            ).decode()
            resp = await client.get(
                "/tiles/direct-log/key",
                headers={
                    "X-Fault-Script": script_b64,
                    "X-Attempt-Index": "0",
                    "X-Drill-Seed": str(UNIQUE_SEED + 1),
                    "X-Tile-Position": "3",
                    "X-Batch-Id": "direct-header-batch-xyz",
                    "X-Tile-Id": "direct-log-tile",
                },
            )
            assert resp.status_code == 200, resp.text
            body = resp.json()
            assert body["fault_outcome"] == "ok"
            adopted = body["resolved_delay_ms"]
            assert 12.0 <= adopted < 20.0

            listing = await client.get(
                "/control/attempts",
                params={"batch_id": "direct-header-batch-xyz"},
            )
            data = listing.json()
            assert data["total_matching"] == 1
            rec = data["attempts"][0]
            assert rec["delay_ms"] == adopted
            assert rec["tile_position"] == 3
            assert rec["attempt_index"] == 0
            assert rec["script_outcome"] == "ok"
            assert rec["resolved_via"] == "coordinate-seed"
            return rec
        finally:
            await client.aclose()

    rec = asyncio.run(scenario())
    assert rec["key"] == "direct-log/key"


# ---------------------------------------------------------------------------
# Storage direct interface accepts the original-format fault sequence
# ---------------------------------------------------------------------------

def test_storage_direct_post_accepts_original_sequence_and_typing():
    with TestClient(storage_app) as sc:
        # Original FaultScript shape: sequence with a permanent outcome whose
        # status deliberately is the default 503.
        resp = sc.post(
            "/tiles/direct/perm-masked",
            json={
                "sequence": [
                    {"outcome": "permanent", "status": 503,
                     "message": "permanent disguised as 503"}
                ],
                "seed": UNIQUE_SEED + 2,
                "tile_position": 0,
                "attempt_index": 0,
                "batch_id": "direct-post-perm",
            },
        )
        assert resp.status_code == 503
        body = resp.json()
        assert body["fault_outcome"] == "permanent"
        assert resp.headers["x-fault-outcome"] == "permanent"
        assert resp.headers["x-fault-delay-ms"] == "0.000"

        listing = sc.get(
            "/control/attempts", params={"batch_id": "direct-post-perm"}
        ).json()
        rec = listing["attempts"][0]
        assert rec["script_outcome"] == "permanent"
        assert rec["http_status"] == 503
        assert rec["delay_ms"] == 0.0

        # Resolution preview accepts the same original sequence format.
        preview = sc.post(
            "/control/fault/resolve",
            json={
                "delay_ms": 10,
                "jitter_ms": 5,
                "sequence": [{"outcome": "timeout", "delay_ms": 42}],
                "seed": 5,
                "tile_position": 7,
                "attempt_index": 0,
            },
        )
        assert preview.status_code == 200, preview.text
        pv = preview.json()
        assert pv["attempt_index"] == 0 and pv["tile_position"] == 7
        spec = pv["spec"]
        assert spec["outcome"] == "timeout"
        assert spec["delay_ms"] == 42.0


def test_storage_control_metrics_exposes_recent_attempts():
    with TestClient(storage_app) as sc:
        metrics = sc.get("/control/metrics").json()
        assert "attempts_recorded" in metrics
        assert isinstance(metrics["recent_attempts"], list)
        assert metrics["max_concurrency"] >= 1
