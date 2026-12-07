"""FastAPI object-storage simulator used by the Docker Compose topology.

It serves deterministic tile objects and can simulate slow responses and
temporary/permanent errors per request via fault directives forwarded by the
drill engine (``X-Fault-Script`` base64 JSON + ``X-Attempt-Index``).

A server-side concurrency semaphore (``STORAGE_MAX_CONCURRENCY``) is the
storage's own bulkhead; slots are released in ``finally`` when the handler
truly ends -- including after the simulated delay.  The drill engine's own
per-batch pool is the operator-facing "存储并发上限"; this cap is a safety net.
"""

from __future__ import annotations

import asyncio
import base64
import hashlib
import json
import os
import time
from collections import deque
from dataclasses import dataclass, field
from typing import Any

from fastapi import FastAPI, Request
from fastapi.responses import JSONResponse

from ..common.faults import FaultScript

MAX_CONCURRENCY = max(1, int(os.getenv("STORAGE_MAX_CONCURRENCY", "32")))
SLOT_WAIT_MS = float(os.getenv("STORAGE_SLOT_WAIT_MS", "5000"))


@dataclass
class StorageServiceMetrics:
    requests_total: int = 0
    ok_total: int = 0
    error_total: int = 0
    in_flight: int = 0
    peak_in_flight: int = 0
    slot_rejected_total: int = 0
    events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=50))

    def snapshot(self) -> dict[str, Any]:
        return {
            "service": "storage-sim",
            "max_concurrency": MAX_CONCURRENCY,
            "requests_total": self.requests_total,
            "ok_total": self.ok_total,
            "error_total": self.error_total,
            "in_flight": self.in_flight,
            "peak_in_flight": self.peak_in_flight,
            "slot_rejected_total": self.slot_rejected_total,
            "recent_events": list(self.events)[-20:],
        }


app = FastAPI(
    title="对象存储故障模拟器 (storage-sim)",
    version="1.0.0",
    description="Tile object storage with injectable latency/errors and a "
    "server-side concurrency cap.",
)
_semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
metrics = StorageServiceMetrics()


def _script_from_request(request: Request) -> FaultScript:
    raw = request.headers.get("x-fault-script")
    if not raw:
        return FaultScript()
    try:
        decoded = base64.urlsafe_b64decode(raw.encode("ascii"))
        data = json.loads(decoded.decode("utf-8"))
        return FaultScript.from_dict(data)
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"invalid X-Fault-Script header: {exc}") from exc


def _tile_payload(key: str, attempt: int) -> dict[str, Any]:
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    return {
        "service": "storage-sim",
        "bucket": "tile-drill-bucket",
        "key": key,
        "etag": digest[:20],
        "sha256": digest,
        "bytes": 512 + (int(digest[:8], 16) % 4096),
        "content_type": "application/vnd.mapbox-vector-tile",
        "attempt": attempt + 1,
    }


@app.get("/healthz", tags=["meta"])
async def healthz() -> dict[str, Any]:
    return {"status": "ok", "service": "storage-sim",
            "max_concurrency": MAX_CONCURRENCY}


@app.get("/control/metrics", tags=["control"])
async def control_metrics() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/tiles/{key:path}", tags=["tiles"])
async def read_tile(key: str, request: Request):
    metrics.requests_total += 1
    attempt_index = int(request.headers.get("x-attempt-index", "0") or "0")
    try:
        script = _script_from_request(request)
    except ValueError as exc:
        metrics.error_total += 1
        return JSONResponse(status_code=400,
                            content={"error": "bad_fault_directive",
                                     "message": str(exc)})

    wait_ms = float(request.headers.get("x-slot-wait-ms", str(SLOT_WAIT_MS)))
    loop = asyncio.get_running_loop()
    acquired = False
    try:
        try:
            await asyncio.wait_for(_semaphore.acquire(), timeout=max(0.0, wait_ms) / 1000.0)
            acquired = True
        except asyncio.TimeoutError:
            metrics.slot_rejected_total += 1
            metrics.error_total += 1
            metrics.events.append({
                "t": round(time.perf_counter(), 3),
                "kind": "server_slot_congested", "key": key,
            })
            return JSONResponse(
                status_code=503,
                content={"error": "storage_server_congested",
                         "message": f"storage cap {MAX_CONCURRENCY} reached; "
                                    f"waited {wait_ms:.0f}ms",
                         "key": key},
            )

        metrics.in_flight += 1
        metrics.peak_in_flight = max(metrics.peak_in_flight, metrics.in_flight)
        spec = script.attempt(attempt_index)
        started = loop.time()
        if spec.delay_ms > 0:
            # Keep the sleep awaitable so the request handler (and the slot
            # finally-block) runs for the full simulated latency even when the
            # caller's drill timeout has already fired on its side.
            await asyncio.sleep(spec.delay_ms / 1000.0)
        latency_ms = round((loop.time() - started) * 1000.0, 2)

        if not spec.ok:
            metrics.error_total += 1
            metrics.events.append({
                "kind": "fault_response", "key": key,
                "attempt": attempt_index + 1, "outcome": spec.outcome,
                "latency_ms": latency_ms,
            })
            return JSONResponse(
                status_code=spec.status or 503,
                content={
                    "error": f"injected_{spec.outcome}",
                    "message": spec.message,
                    "key": key,
                    "attempt": attempt_index + 1,
                    "simulated_latency_ms": latency_ms,
                },
            )

        metrics.ok_total += 1
        payload = _tile_payload(key, attempt_index)
        payload["simulated_latency_ms"] = latency_ms
        return payload
    finally:
        if acquired:
            metrics.in_flight = max(0, metrics.in_flight - 1)
            _semaphore.release()
