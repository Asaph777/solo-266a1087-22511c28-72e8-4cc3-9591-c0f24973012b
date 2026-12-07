"""Integration tests for the real HTTP storage driver + storage-sim ASGI app.

These exercise the same two-process wiring used by docker-compose (engine ->
HttpStorageBackend -> storage FastAPI service) without needing a Docker
daemon or a TCP port: httpx ASGITransport talks directly to the storage app.
"""

import asyncio

import httpx
import pytest

from _util import make_config, tile
from app.common.faults import FaultScript
from app.drill.engine import DrillEngine
from app.drill.layers import HttpStorageBackend
from app.drill.metrics import DrillMetrics
from app.storage_service.main import app as storage_app


async def _http_engine(metrics=None):
    transport = httpx.ASGITransport(app=storage_app)
    client = httpx.AsyncClient(
        transport=transport, base_url="http://storage-sim:8001", timeout=None
    )
    backend = HttpStorageBackend(client, "http://storage-sim:8001")
    engine = DrillEngine(storage_layer=backend, metrics=metrics or DrillMetrics())
    return client, engine


def test_http_storage_flaky_then_retry_shared_quota():
    async def scenario():
        client, engine = await _http_engine()
        try:
            cfg = make_config(
                retry_quota=1,
                storage_concurrency=1,
                storage_timeout_ms=2000,
                storage_fault=FaultScript(delay_ms=5, fail_times=1),
            )
            report = await engine.run_batch(cfg, [tile("http-flaky", key="a/b/c")])
            return report
        finally:
            await client.aclose()

    report = asyncio.run(scenario())
    r = report["results"][0]
    assert r["status"] == "ok", r["message"]
    assert r["storage_attempts"] == 2
    assert r["query_attempts"] == 1
    assert r["quota_charged"] == 1
    assert r["tile_data"]["service"] == "storage-sim"
    assert r["tile_data"]["key"] == "a/b/c"


def test_http_late_response_releases_engine_slot_after_real_end():
    async def scenario():
        metrics = DrillMetrics()
        client, engine = await _http_engine(metrics)
        try:
            cfg = make_config(
                retry_quota=0,
                storage_concurrency=1,
                storage_timeout_ms=60,
                deadline_ms=3000,
                slot_wait_ms=100,
                storage_fault=FaultScript(delay_ms=250),
            )
            report = await engine.run_batch(cfg, [tile("http-late", key="late/x")])
            r = report["results"][0]
            assert r["reason"] == "storage_timeout"
            assert engine.last_pool.in_use == 1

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
    assert r["reason"] == "storage_timeout"
    assert r["storage_attempts"] == 1


def test_storage_service_direct_endpoints_and_fault_headers():
    from fastapi.testclient import TestClient

    with TestClient(storage_app) as sc:
        h = sc.get("/healthz")
        assert h.status_code == 200
        assert h.json()["service"] == "storage-sim"

        ok = sc.get("/tiles/10/843/408")
        assert ok.status_code == 200
        assert ok.json()["etag"]

        import base64
        import json

        script = base64.urlsafe_b64encode(
            json.dumps({"delay_ms": 1, "fail_times": 1, "fail_kind": "transient"}).encode()
        ).decode()
        err = sc.get("/tiles/some/key", headers={
            "X-Attempt-Index": "0",
            "X-Fault-Script": script,
        })
        assert err.status_code == 503
        assert err.json()["error"] == "injected_transient"

        metrics = sc.get("/control/metrics").json()
        assert metrics["requests_total"] >= 3
