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
from ..common.faults import FaultScript, AttemptSpec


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


@dataclass
class LayerResult:
    payload: dict[str, Any]
    attempt_index: int
    spec: AttemptSpec
    layer: str


def raise_for_spec(spec: AttemptSpec, layer: str) -> None:
    if spec.outcome == "timeout":
        raise LayerTimeoutError(
            f"[{layer}] simulated timeout: {spec.message or 'slow response'}",
            status=spec.status or 504,
        )
    if spec.outcome == "permanent":
        raise LayerPermanentError(
            f"[{layer}] permanent error: {spec.message or 'permanent failure'}",
            status=spec.status or 404,
        )
    if spec.outcome == "transient":
        raise LayerTransientError(
            f"[{layer}] transient error: {spec.message or 'temporary failure'}",
            status=spec.status or 503,
        )


class QueryLayerSim:
    """Layer 1: the query-service handling stage."""

    name = "query-service"

    async def invoke(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        rng: random.Random | None = None,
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
    ) -> LayerResult: ...


class HttpStorageBackend:
    """Layer 2 driver for the standalone ``storage-sim`` FastAPI service."""

    name = "object-storage-http"

    def __init__(self, client: httpx.AsyncClient, base_url: str) -> None:
        self._client = client
        self.base_url = base_url.rstrip("/")

    async def invoke(
        self,
        job: TileJob,
        script: FaultScript,
        attempt_index: int,
        rng: random.Random | None = None,
    ) -> LayerResult:
        script_b64 = base64.urlsafe_b64encode(
            json.dumps(script.to_dict(), ensure_ascii=False).encode("utf-8")
        ).decode("ascii")
        headers = {
            "X-Attempt-Index": str(attempt_index),
            "X-Fault-Script": script_b64,
        }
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

        if response.status_code == 200:
            try:
                payload = response.json()
            except json.JSONDecodeError as exc:
                raise LayerTransientError(
                    f"storage returned non-JSON 200: {response.text[:200]}"
                ) from exc
            spec = script.attempt(attempt_index, rng)
            return LayerResult(payload=payload, attempt_index=attempt_index,
                               spec=spec, layer="object-storage")

        body = response.text[:300]
        if response.status_code in (404, 410):
            raise LayerPermanentError(
                f"storage HTTP {response.status_code}: {body}",
                status=response.status_code,
            )
        raise LayerTransientError(
            f"storage HTTP {response.status_code}: {body}",
            status=response.status_code,
        )
