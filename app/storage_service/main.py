"""FastAPI object-storage simulator used by the Docker Compose topology.

It serves deterministic tile objects and can simulate slow responses and
temporary/permanent/timeout errors per request via fault directives.

Fault scripts arrive in the **original** ``FaultScript`` JSON format in three
equivalent ways:

* ``GET /tiles/{key}`` with the ``X-Fault-Script`` header (base64 JSON) plus
  ``X-Attempt-Index`` -- the drill engine's wire protocol;
* ``POST /tiles/{key}`` with a JSON body that is the original script (the
  same fields as the batch API's ``storage_fault``) plus optional correlation
  fields ``seed`` / ``tile_position`` / ``attempt_index``;
* ``POST /control/fault/resolve`` -- pure resolution preview of a script
  (no tile read, no delay executed).

Replay determinism: when the caller supplies ``X-Drill-Seed`` (and optionally
``X-Tile-Position``), the per-attempt jitter is resolved with the same
coordinate-keyed RNG as the drill engine
(:func:`app.common.faults.resolve_attempt`), so the delay adopted for
``(batch seed, tile position, storage attempt ordinal)`` is identical across
runs and independent of concurrency ordering.  Every executed read is recorded
in the attempt log and queryable via ``GET /control/attempts`` together with
the exact script delay that was slept.

A server-side concurrency semaphore (``STORAGE_MAX_CONCURRENCY``) is the
storage's own bulkhead; slots are released in ``finally`` when the handler
truly ends -- including after the simulated delay.  The drill engine's own
per-batch pool is the operator-facing "存储并发上限"; this cap is a safety net.

Fault classification note: the response always carries the **scripted**
outcome (``X-Fault-Outcome`` / ``fault_outcome``), even when the script's
``status`` deliberately disagrees with HTTP semantics (a permanent fault may
be served with HTTP 503 or 200).  The drill engine classifies by that script
type.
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
from pydantic import BaseModel, Field

from ..common.faults import (
    FaultScript,
    resolve_attempt,
)

MAX_CONCURRENCY = max(1, int(os.getenv("STORAGE_MAX_CONCURRENCY", "32")))
SLOT_WAIT_MS = float(os.getenv("STORAGE_SLOT_WAIT_MS", "5000"))
ATTEMPT_LOG_MAXLEN = max(100, int(os.getenv("STORAGE_ATTEMPT_LOG_MAXLEN", "2000")))


@dataclass
class StorageServiceMetrics:
    requests_total: int = 0
    ok_total: int = 0
    error_total: int = 0
    in_flight: int = 0
    peak_in_flight: int = 0
    slot_rejected_total: int = 0
    attempt_seq: int = 0
    events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=50))
    attempts: deque[dict[str, Any]] = field(
        default_factory=lambda: deque(maxlen=ATTEMPT_LOG_MAXLEN)
    )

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
            "attempts_recorded": len(self.attempts),
            "recent_events": list(self.events)[-20:],
            "recent_attempts": list(self.attempts)[-20:],
        }


app = FastAPI(
    title="对象存储故障模拟器 (storage-sim)",
    version="1.1.0",
    description="Tile object storage with injectable latency/errors, "
    "coordinate-seeded replay and an executed-attempt log.",
)
_semaphore = asyncio.Semaphore(MAX_CONCURRENCY)
metrics = StorageServiceMetrics()


# ---------------------------------------------------------------------------
# Fault directive parsing
# ---------------------------------------------------------------------------

def _script_from_header(request: Any) -> FaultScript:
    raw = request.headers.get("x-fault-script")
    if not raw:
        return FaultScript()
    try:
        decoded = base64.urlsafe_b64decode(raw.encode("ascii"))
        data = json.loads(decoded.decode("utf-8"))
        return FaultScript.from_dict(data)
    except Exception as exc:  # noqa: BLE001
        raise ValueError(f"invalid X-Fault-Script header: {exc}") from exc


def _optional_int(value: str | None) -> int | None:
    if value is None or value.strip() == "":
        return None
    try:
        return int(value)
    except (TypeError, ValueError):
        return None


def _correlation_from_headers(request: Any) -> dict[str, Any]:
    return {
        "batch_id": request.headers.get("x-batch-id") or None,
        "tile_id": request.headers.get("x-tile-id") or None,
        "tile_position": _optional_int(request.headers.get("x-tile-position")),
        "seed": _optional_int(request.headers.get("x-drill-seed")),
        "attempt_index": _optional_int(request.headers.get("x-attempt-index")) or 0,
        "wait_ms": float(
            request.headers.get("x-slot-wait-ms", str(SLOT_WAIT_MS))
        ),
    }


# Original FaultScript fields, accepted directly by the POST read endpoint and
# the resolve preview.  Extra correlation keys are ignored by
# FaultScript.from_dict.
class FaultDirectBody(BaseModel):
    delay_ms: float = Field(0.0, ge=0, le=600_000)
    jitter_ms: float = Field(0.0, ge=0, le=600_000)
    fail_times: int = Field(0, ge=0, le=100)
    fail_kind: str = "transient"
    fail_delay_ms: float | None = Field(None, ge=0, le=600_000)
    error_status: int = Field(503, ge=100, le=599)
    error_message: str = Field("injected simulated fault", max_length=500)
    sequence: list[dict[str, Any]] = Field(default_factory=list)

    # Correlation / routing context (not part of the FaultScript itself).
    attempt_index: int = Field(0, ge=0, le=10000)
    seed: int | None = None
    tile_position: int | None = Field(None, ge=0, le=100000)
    batch_id: str | None = Field(None, max_length=128)
    tile_id: str | None = Field(None, max_length=200)
    slot_wait_ms: float | None = Field(None, ge=0, le=600_000)

    def to_script(self) -> FaultScript:
        return FaultScript.from_dict(
            self.model_dump(
                exclude={
                    "attempt_index", "seed", "tile_position",
                    "batch_id", "tile_id", "slot_wait_ms",
                }
            )
        )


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


def _resolve_for_execution(
    script: FaultScript, corr: dict[str, Any]
) -> tuple[Any, str]:
    """Resolve the attempt spec, preferring coordinate-seeded determinism."""
    seed = corr.get("seed")
    position = corr.get("tile_position")
    attempt_index = int(corr.get("attempt_index") or 0)
    if seed is not None and position is not None:
        spec = resolve_attempt(
            script,
            seed=seed,
            tile_position=position,
            layer="storage",
            attempt_index=attempt_index,
        )
        return spec, "coordinate-seed"
    # Direct call without replay coordinates: preserve the historical
    # behaviour (entropy-seeded jitter) for ad-hoc fault headers.
    return script.attempt(attempt_index), "script-default-rng"


def _fault_headers(spec: Any, attempt_index: int) -> dict[str, str]:
    return {
        "X-Fault-Outcome": spec.outcome,
        "X-Fault-Delay-Ms": f"{spec.delay_ms:.3f}",
        "X-Attempt-Index": str(attempt_index),
    }


async def _serve_tile_read(
    key: str,
    script: FaultScript,
    corr: dict[str, Any],
) -> JSONResponse:
    """Execute one simulated storage read: bulkhead, script delay, response."""
    attempt_index = int(corr.get("attempt_index") or 0)
    wait_ms = float(corr.get("wait_ms") or SLOT_WAIT_MS)
    loop = asyncio.get_running_loop()

    acquired = False
    try:
        try:
            await asyncio.wait_for(
                _semaphore.acquire(), timeout=max(0.0, wait_ms) / 1000.0
            )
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
                content={
                    "error": "storage_server_congested",
                    "message": f"storage cap {MAX_CONCURRENCY} reached; "
                               f"waited {wait_ms:.0f}ms",
                    "key": key,
                    "fault_outcome": None,
                },
            )

        metrics.in_flight += 1
        metrics.peak_in_flight = max(metrics.peak_in_flight, metrics.in_flight)

        spec, resolved_via = _resolve_for_execution(script, corr)
        started = loop.time()
        if spec.delay_ms > 0:
            # Keep the sleep awaitable so the request handler (and the slot
            # finally-block) runs for the full simulated latency even when the
            # caller's drill timeout has already fired on its side.
            await asyncio.sleep(spec.delay_ms / 1000.0)
        latency_ms = round((loop.time() - started) * 1000.0, 2)

        headers = _fault_headers(spec, attempt_index)

        if not spec.ok:
            metrics.error_total += 1
            metrics.events.append({
                "kind": "fault_response", "key": key,
                "attempt": attempt_index + 1, "outcome": spec.outcome,
                "delay_ms": round(spec.delay_ms, 4),
                "http_status": spec.status or 503,
                "latency_ms": latency_ms,
            })
            content: dict[str, Any] = {
                "error": f"injected_{spec.outcome}",
                "message": spec.message,
                "key": key,
                "attempt": attempt_index + 1,
                "attempt_index": attempt_index,
                "fault_outcome": spec.outcome,
                "resolved_delay_ms": round(spec.delay_ms, 4),
                "resolved_status": spec.status or 503,
                "simulated_latency_ms": latency_ms,
                "resolved_via": resolved_via,
                "seed": corr.get("seed"),
                "tile_position": corr.get("tile_position"),
                "batch_id": corr.get("batch_id"),
            }
            response = JSONResponse(
                status_code=spec.status or 503, content=content, headers=headers
            )
        else:
            metrics.ok_total += 1
            payload = _tile_payload(key, attempt_index)
            payload.update({
                "simulated_latency_ms": latency_ms,
                "fault_outcome": "ok",
                "resolved_delay_ms": round(spec.delay_ms, 4),
                "resolved_via": resolved_via,
                "seed": corr.get("seed"),
                "tile_position": corr.get("tile_position"),
                "batch_id": corr.get("batch_id"),
            })
            response = JSONResponse(status_code=200, content=payload, headers=headers)

        # Record the executed attempt with the exact script delay adopted.
        metrics.attempt_seq += 1
        metrics.attempts.append({
            "seq": metrics.attempt_seq,
            "logged_at": time.time(),
            "batch_id": corr.get("batch_id"),
            "tile_id": corr.get("tile_id"),
            "key": key,
            "tile_position": corr.get("tile_position"),
            "seed": corr.get("seed"),
            "layer": "storage",
            "attempt_index": attempt_index,
            "attempt_no": attempt_index + 1,
            "script_outcome": spec.outcome,
            "delay_ms": round(spec.delay_ms, 4),
            "script_status": spec.status,
            "http_status": response.status_code,
            "latency_ms": latency_ms,
            "resolved_via": resolved_via,
            "message": (spec.message or "")[:200],
        })
        return response
    finally:
        if acquired:
            metrics.in_flight = max(0, metrics.in_flight - 1)
            _semaphore.release()


@app.get("/healthz", tags=["meta"])
async def healthz() -> dict[str, Any]:
    return {"status": "ok", "service": "storage-sim",
            "version": app.version,
            "max_concurrency": MAX_CONCURRENCY}


@app.get("/control/metrics", tags=["control"])
async def control_metrics() -> dict[str, Any]:
    return metrics.snapshot()


@app.get("/control/attempts", tags=["control"],
         summary="查询存储实际执行过的尝试及其采用的脚本延时")
async def control_attempts(
    batch_id: str | None = None,
    seed: int | None = None,
    tile_position: int | None = None,
    key: str | None = None,
    outcome: str | None = None,
    limit: int = 200,
) -> dict[str, Any]:
    """Return the executed-attempt log, newest ``limit`` records last.

    Correlate replay runs by ``seed`` + ``tile_position`` + ``attempt_index``;
    each record carries the resolved ``delay_ms`` the storage actually slept
    and the scripted ``script_outcome`` it returned.
    """
    items = list(metrics.attempts)
    if batch_id is not None:
        items = [a for a in items if a.get("batch_id") == batch_id]
    if seed is not None:
        items = [a for a in items if a.get("seed") == seed]
    if tile_position is not None:
        items = [a for a in items if a.get("tile_position") == tile_position]
    if key is not None:
        items = [a for a in items if a.get("key") == key]
    if outcome is not None:
        items = [a for a in items if a.get("script_outcome") == outcome]
    limit = max(1, min(int(limit), ATTEMPT_LOG_MAXLEN))
    return {
        "total_matching": len(items),
        "log_capacity": ATTEMPT_LOG_MAXLEN,
        "returned": min(len(items), limit),
        "attempts": items[-limit:],
    }


@app.post(
    "/control/fault/resolve",
    tags=["control"],
    summary="按原格式故障序列预览某一次尝试的解析结果（不执行延时）",
)
async def control_fault_resolve(body: FaultDirectBody) -> dict[str, Any]:
    script = body.to_script()
    spec, via = _resolve_for_execution(script, {
        "seed": body.seed,
        "tile_position": body.tile_position,
        "attempt_index": body.attempt_index,
    })
    return {
        "attempt_index": body.attempt_index,
        "seed": body.seed,
        "tile_position": body.tile_position,
        "resolved_via": via,
        "spec": {
            "outcome": spec.outcome,
            "delay_ms": round(spec.delay_ms, 4),
            "status": spec.status,
            "message": spec.message,
        },
    }


@app.get("/tiles/{key:path}", tags=["tiles"])
async def read_tile(key: str, request: Request) -> JSONResponse:
    metrics.requests_total += 1
    try:
        script = _script_from_header(request)
    except ValueError as exc:
        metrics.error_total += 1
        return JSONResponse(status_code=400,
                            content={"error": "bad_fault_directive",
                                     "message": str(exc)})
    corr = _correlation_from_headers(request)
    return await _serve_tile_read(key, script, corr)


@app.post("/tiles/{key:path}", tags=["tiles"],
          summary="直连接口：请求体即原格式 FaultScript（可带 seed/position）")
async def read_tile_direct(key: str, body: FaultDirectBody) -> JSONResponse:
    metrics.requests_total += 1
    script = body.to_script()
    corr = {
        "batch_id": body.batch_id,
        "tile_id": body.tile_id,
        "tile_position": body.tile_position,
        "seed": body.seed,
        "attempt_index": body.attempt_index,
        "wait_ms": body.slot_wait_ms if body.slot_wait_ms is not None else SLOT_WAIT_MS,
    }
    return await _serve_tile_read(key, script, corr)
