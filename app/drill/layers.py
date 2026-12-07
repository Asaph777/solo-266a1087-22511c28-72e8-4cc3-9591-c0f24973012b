"""The two drill layers.

* :class:`QueryLayerSim` -- the simulated "query service" layer (layer 1).
  It interprets a :class:`FaultScript` and can be slow or return transient /
  permanent / timeout faults.
* :class:`StorageLayerSim` -- the in-process simulated object storage
  (layer 2).  Every tile read goes through this layer in the default
  deployment.
* :class:`HttpStorageBackend` -- the same storage layer backed by the
  standalone ``storage-sim`` FastAPI container over HTTP.  Fault scripts are
  forwarded per attempt so both deployments behave identically.

The engine owns timeouts and retry policy; these callables only simulate one
attempt of one layer.
"""

from __future__ import annotations

import base64
import hashlib
import json
import random
from dataclasses import dataclass
from typing import Any, Protocol
from urllib.parse import quote

import httpx

from ..common.errors import (
    LayerPermanentError,
    LayerTransientError,
    LayerTimeoutError,
)
from ..common.faults import (
    VALID_OUTCOMES,
    FaultScript,
    AttemptSpec,
    coordinate_rng,
)


@dataclass
class TileJob:
    tile_id: str
    z: int | None = None
    x: int | None = None
    y: int | None = None
    key: str | None = None

    def storage_key(self) -> str:
        if self.key:
            return self.key
        if self.z is not None and self.x is not None and self.y is not None:
            return f"{self.z}/{self.x}/{self.y}"
        return self.tile_id


@dataclass(frozen=True)
class AttemptCorrelation:
    """Stable coordinates forwarded to the HTTP storage service.

    ``tile_position`` is the tile's index in the batch request's ``tiles``
    list; ``attempt_index`` is the layer's 0-based dispatch ordinal for that
    tile.  Together with the batch ``seed`` they make injected jitter
    reproducible independent of concurrency ordering.
    """

    batch_id: str
    seed: int | None
    tile_position: int
    tile_id: str = ""


@dataclass
class LayerResult:
    payload: dict[str, Any]
    attempt_index: int
    spec: AttemptSpec
    layer: str


def raise_for_spec(spec: AttemptSpec, layer: str) -> None:
    if spec.outcome == "timeout":
        exc = LayerTimeoutError(
            f"[{layer}] simulated timeout: {spec.message or 'slow response'}",
            status=spec.status or 504,
        )
        exc.spec = spec  # type: ignore[attr-defined]
        raise exc
    if spec.outcome == "permanent":
        exc = LayerPermanentError(
            f"[{layer}] permanent error: {spec.message or 'permanent failure'}",
            status=spec.status or 404,
        )
        exc.spec = spec  # type: ignore[attr-defined]
        raise exc
    if spec.outcome == "transient":
        exc = LayerTransientError(
            f"[{layer}] transient error: {spec.message or 'temporary failure'}",
            status=spec.status or 503,
        )
        exc.spec = spec  # type: ignore[attr-defined]
        raise exc


class QueryLayerSim:
    """Layer 1: the query-service handling stage."""

    name = "query-service"

    async def invoke(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        rng: random.Random | None = None,
        corr: AttemptCorrelation | None = None,
    ) -> LayerResult:
        spec = script.attempt(attempt_index, rng)
        if spec.delay_ms > 0:
            # Real async sleep: the engine's timeout race can outrun it and
            # the task keeps running to model a late response.
            import asyncio

            await asyncio.sleep(spec.delay_ms / 1000.0)
        if not spec.ok:
            raise_for_spec(spec, self.name)
        return LayerResult(
            payload={
                "layer": self.name,
                "tile_id": job.tile_id,
                "storage_key": job.storage_key(),
                "route": "drill-query-plane",
                "attempt": attempt_index + 1,
            },
            attempt_index=attempt_index,
            spec=spec,
            layer=self.name,
        )


def _tile_object_payload(job: TileJob, attempt_index: int, backend: str) -> dict[str, Any]:
    key = job.storage_key()
    digest = hashlib.sha256(key.encode("utf-8")).hexdigest()
    size = 512 + (int(digest[:8], 16) % 4096)
    return {
        "layer": "object-storage",
        "backend": backend,
        "bucket": "tile-drill-bucket",
        "key": key,
        "etag": digest[:20],
        "sha256": digest,
        "bytes": size,
        "content_type": "application/vnd.mapbox-vector-tile",
        "attempt": attempt_index + 1,
    }


class StorageLayerSim:
    """Layer 2: in-process object storage simulator (mandatory tile read)."""

    name = "object-storage"

    async def invoke(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        rng: random.Random | None = None,
        corr: AttemptCorrelation | None = None,
    ) -> LayerResult:
        import asyncio

        spec = script.attempt(attempt_index, rng)
        if spec.delay_ms > 0:
            await asyncio.sleep(spec.delay_ms / 1000.0)
        if not spec.ok:
            raise_for_spec(spec, self.name)
        return LayerResult(
            payload=_tile_object_payload(job, attempt_index, backend="inprocess"),
            attempt_index=attempt_index,
            spec=spec,
            layer=self.name,
        )


class StorageBackend(Protocol):
    name: str

    async def invoke(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        rng: random.Random | None = None,
        corr: AttemptCorrelation | None = None,
    ) -> LayerResult: ...


def _script_outcome_from_response(response: httpx.Response) -> str | None:
    """Read the authoritative scripted outcome echoed by storage-sim.

    The storage service always echoes the resolved ``FaultScript`` outcome in
    the ``X-Fault-Outcome`` header (and in the JSON body for fault responses).
    This is what the engine must classify on -- the injected script is the
    source of truth even when the scripted ``status`` deliberately disagrees
    with HTTP semantics (e.g. a ``permanent`` fault carried by HTTP 503/200).
    """
    header_value = response.headers.get("x-fault-outcome", "").strip().lower()
    if header_value in VALID_OUTCOMES:
        return header_value
    try:
        body = response.json()
    except (json.JSONDecodeError, httpx.DecodingError):
        return None
    if isinstance(body, dict):
        value = str(body.get("fault_outcome", "")).strip().lower()
        if value in VALID_OUTCOMES:
            return value
    return None


class HttpStorageBackend:
    """Layer 2 driver for the standalone ``storage-sim`` FastAPI service."""

    name = "object-storage-http"

    def __init__(self, client: httpx.AsyncClient, base_url: str) -> None:
        self._client = client
        self.base_url = base_url.rstrip("/")

    def _build_headers(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        corr: AttemptCorrelation | None,
    ) -> dict[str, str]:
        script_b64 = base64.urlsafe_b64encode(
            json.dumps(script.to_dict(), ensure_ascii=False).encode("utf-8")
        ).decode("ascii")
        headers = {
            "X-Attempt-Index": str(attempt_index),
            "X-Fault-Script": script_b64,
        }
        if corr is not None:
            headers["X-Batch-Id"] = corr.batch_id
            headers["X-Tile-Position"] = str(corr.tile_position)
            headers["X-Tile-Id"] = corr.tile_id or job.tile_id
            if corr.seed is not None:
                headers["X-Drill-Seed"] = str(corr.seed)
        return headers

    async def invoke(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        rng: random.Random | None = None,
        corr: AttemptCorrelation | None = None,
    ) -> LayerResult:
        headers = self._build_headers(job, script, attempt_index, corr)
        key = quote(job.storage_key(), safe="/")
        url = f"{self.base_url}/tiles/{key}"
        try:
            # The shared client has no protocol timeout: the drill engine owns
            # the per-layer timeout and deliberately does not cancel the
            # in-flight call when its race expires.
            response = await self._client.get(url, headers=headers)
        except httpx.TimeoutException as exc:
            raise LayerTimeoutError(f"storage HTTP timeout: {exc}") from exc
        except httpx.HTTPError as exc:
            raise LayerTransientError(f"storage HTTP transport error: {exc}") from exc

        # Local deterministic resolution (same coordinate key the storage
        # service uses) -- used for the returned LayerResult.spec and as a
        # fallback when an older storage peer does not echo the outcome.
        local_spec = script.attempt(
            attempt_index, rng or coordinate_rng(
                corr.seed if corr is not None else None,
                corr.tile_position if corr is not None else 0,
                "storage",
                attempt_index,
            )
        )
        script_outcome = _script_outcome_from_response(response)

        if response.status_code == 200 and script_outcome not in (
            "transient", "permanent", "timeout",
        ):
            try:
                payload = response.json()
            except json.JSONDecodeError as exc:
                raise LayerTransientError(
                    f"storage returned non-JSON 200: {response.text[:200]}"
                ) from exc
            spec = local_spec
            if script_outcome == "ok":
                spec = AttemptSpec(
                    outcome="ok",
                    delay_ms=float(payload.get("resolved_delay_ms",
                                             local_spec.delay_ms) or 0.0),
                    message="",
                    status=200,
                )
            return LayerResult(payload=payload, attempt_index=attempt_index,
                               spec=spec, layer="object-storage")

        body = response.text[:300]
        detail = (
            f"storage script outcome={script_outcome or local_spec.outcome} "
            f"HTTP {response.status_code}: {body}"
        )

        # Authoritative classification: the injected script type decides the
        # reason code and retry decision, regardless of the HTTP status.
        # This is what makes a scripted ``permanent`` fault that is carried by
        # HTTP 503 (or even 200) terminate immediately instead of retrying.
        if script_outcome == "permanent":
            raise LayerPermanentError(
                f"[{self.name}] permanent fault by script: {detail}",
                status=response.status_code,
            )
        if script_outcome == "timeout":
            raise LayerTimeoutError(
                f"[{self.name}] timeout fault by script: {detail}",
                status=response.status_code or 504,
            )
        if script_outcome == "transient":
            raise LayerTransientError(
                f"[{self.name}] transient fault by script: {detail}",
                status=response.status_code or 503,
            )

        # No scripted-outcome echo (older/peer storage or an infrastructure
        # response such as the storage's own server-capacity 503): fall back
        # to the locally resolved script when it is itself a fault, then to
        # plain HTTP status semantics.
        if local_spec.outcome == "permanent":
            raise LayerPermanentError(
                f"[{self.name}] permanent fault by script: {detail}",
                status=response.status_code or local_spec.status or 404,
            )
        if local_spec.outcome == "timeout":
            raise LayerTimeoutError(
                f"[{self.name}] timeout fault by script: {detail}",
                status=response.status_code or local_spec.status or 504,
            )
        if local_spec.outcome == "transient":
            raise LayerTransientError(
                f"[{self.name}] transient fault by script: {detail}",
                status=response.status_code or local_spec.status or 503,
            )

        if response.status_code in (404, 410):
            raise LayerPermanentError(
                f"storage HTTP {response.status_code}: {body}",
                status=response.status_code,
            )
        raise LayerTransientError(
            f"storage HTTP {response.status_code}: {body}",
            status=response.status_code,
        )
