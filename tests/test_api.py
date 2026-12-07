"""HTTP API tests via FastAPI TestClient (in-process storage backend)."""

import time

import pytest
from fastapi.testclient import TestClient

from app.drill.main import create_app


@pytest.fixture
def client():
    app = create_app()
    with TestClient(app) as c:
        yield c


def test_health_and_meta(client):
    r = client.get("/healthz")
    assert r.status_code == 200
    body = r.json()
    assert body["status"] == "ok"
    assert body["storage_backend"] == "inprocess"

    meta = client.get("/api/meta").json()
    assert "quota_rule" in meta
    reasons = {x["reason"] for x in meta["reason_catalog"]}
    assert {"retry_quota_exhausted", "deadline_exceeded", "storage_congested",
            "storage_slot_wait_timeout", "storage_timeout"} <= reasons


def test_batch_healthy_shape(client):
    payload = {
        "tiles": [{"z": 10, "x": 843, "y": 408}, "11/1618/822", "key-only"],
        "concurrency": 3,
        "storage_concurrency": 2,
        "retry_quota": 2,
        "storage_fault": {"delay_ms": 1},
    }
    r = client.post("/api/drill/batch", json=payload)
    assert r.status_code == 200, r.text
    report = r.json()
    assert report["total"] == 3 and report["ok"] == 3 and report["failed"] == 0
    by_id = {t["tile_id"]: t for t in report["results"]}
    assert set(by_id) == {"10/843/408", "11/1618/822", "key-only"}
    t = by_id["10/843/408"]
    assert t["query_attempts"] == 1 and t["storage_attempts"] == 1
    assert t["tile_data"]["etag"]
    assert all("events" in t and isinstance(t["events"], list) for t in report["results"])


def test_batch_shared_quota_starved_over_http(client):
    payload = {
        "tiles": ["shared-starved"],
        "retry_quota": 1,
        "query_fault": {"delay_ms": 1, "fail_times": 1},
        "storage_fault": {"delay_ms": 1, "fail_times": 1},
    }
    r = client.post("/api/drill/batch", json=payload)
    assert r.status_code == 200
    t = r.json()["results"][0]
    assert t["status"] == "failed"
    assert t["reason"] == "retry_quota_exhausted"
    assert t["query_attempts"] == 2 and t["storage_attempts"] == 1
    assert t["quota_charged"] == 1


def test_request_validation_errors(client):
    bad_quota = {"tiles": ["a"], "retry_quota": -1}
    assert client.post("/api/drill/batch", json=bad_quota).status_code == 422

    empty_tiles = {"tiles": []}
    assert client.post("/api/drill/batch", json=empty_tiles).status_code == 422

    bad_tile = {"tiles": [{"z": 1}]}  # missing x/y/key
    assert client.post("/api/drill/batch", json=bad_tile).status_code == 422

    bad_policy = {"tiles": ["a"], "slot_full_policy": "explode"}
    assert client.post("/api/drill/batch", json=bad_policy).status_code == 422


def test_history_and_batch_lookup(client):
    payload = {"tiles": ["hist-1", "hist-2"], "storage_fault": {"delay_ms": 1}}
    r = client.post("/api/drill/batch", json=payload)
    batch_id = r.json()["batch_id"]

    history = client.get("/api/drill/history").json()["batches"]
    assert any(b["batch_id"] == batch_id for b in history)

    fetched = client.get(f"/api/drill/batches/{batch_id}")
    assert fetched.status_code == 200
    assert fetched.json()["batch_id"] == batch_id
    assert fetched.json()["total"] == 2

    missing = client.get("/api/drill/batches/nope")
    assert missing.status_code == 404


def test_late_response_observable_via_metrics_endpoint(client):
    payload = {
        "tiles": ["api-late"],
        "storage_concurrency": 1,
        "retry_quota": 0,
        "storage_timeout_ms": 60,
        "deadline_ms": 3000,
        "slot_wait_ms": 100,
        "storage_fault": {"delay_ms": 300},
    }
    r = client.post("/api/drill/batch", json=payload)
    assert r.status_code == 200
    t = r.json()["results"][0]
    assert t["reason"] == "storage_timeout"
    assert t["storage_attempts"] == 1

    # The orphaned call ends ~300ms after dispatch; poll the process metrics.
    deadline = time.time() + 3
    late = 0
    in_use = -1
    while time.time() < deadline:
        m = client.get("/api/drill/metrics").json()
        late = m["late_storage_responses"]
        in_use = m["storage_slots_in_use"]
        if late >= 1 and in_use == 0:
            break
        time.sleep(0.05)
    assert late >= 1
    assert in_use == 0

    # The stored batch result is frozen: still the timeout decision.
    batch_id = r.json()["batch_id"]
    frozen = client.get(f"/api/drill/batches/{batch_id}").json()
    ft = frozen["results"][0]
    assert ft["reason"] == "storage_timeout" and ft["storage_attempts"] == 1


def test_console_page_served(client):
    r = client.get("/")
    assert r.status_code == 200
    assert "地图瓦片重试故障演练台" in r.text
    assert "api/drill/batch" in r.text
