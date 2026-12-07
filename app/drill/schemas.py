"""Request / response schemas for the drill HTTP API."""

from __future__ import annotations

from typing import Annotated, Any, Literal, Union

from pydantic import BaseModel, Field, model_validator

from ..common.faults import FaultScript
from .engine import DrillConfig, TileFaultOverrides
from .layers import TileJob


class FaultScriptSpec(BaseModel):
    """Fault injection script for one layer.

    All timings are milliseconds.  ``sequence`` entries may contain keys
    ``outcome`` (ok/transient/permanent/timeout), ``delay_ms``, ``status``
    and ``message``.
    """

    delay_ms: float = Field(0.0, ge=0, le=600_000)
    jitter_ms: float = Field(0.0, ge=0, le=600_000)
    fail_times: int = Field(0, ge=0, le=100)
    fail_kind: Literal["transient", "permanent", "timeout"] = "transient"
    fail_delay_ms: float | None = Field(None, ge=0, le=600_000)
    error_status: int = Field(503, ge=100, le=599)
    error_message: str = Field("injected simulated fault", max_length=500)
    sequence: list[dict[str, Any]] = Field(default_factory=list)

    def to_script(self) -> FaultScript:
        return FaultScript(
            delay_ms=self.delay_ms,
            jitter_ms=self.jitter_ms,
            fail_times=self.fail_times,
            fail_kind=self.fail_kind,
            fail_delay_ms=self.fail_delay_ms,
            error_status=self.error_status,
            error_message=self.error_message,
            sequence=list(self.sequence),
        )


class TileSpec(BaseModel):
    """A tile reference.  Either ``key`` or ``z/x/y`` is required."""

    id: str | None = Field(None, max_length=200)
    z: int | None = Field(None, ge=0, le=22)
    x: int | None = Field(None, ge=0, le=2**31 - 1)
    y: int | None = Field(None, ge=0, le=2**31 - 1)
    key: str | None = Field(None, max_length=500)

    @model_validator(mode="after")
    def _require_reference(self) -> "TileSpec":
        if self.key:
            return self
        if self.z is None or self.x is None or self.y is None:
            raise ValueError("tile must provide either 'key' or all of z/x/y")
        return self

    def to_job(self, index: int) -> TileJob:
        tile_id = self.id
        if tile_id is None:
            if self.key:
                tile_id = self.key
            else:
                tile_id = f"{self.z}/{self.x}/{self.y}"
        return TileJob(
            tile_id=tile_id,
            z=self.z,
            x=self.x,
            y=self.y,
            key=self.key or (f"{self.z}/{self.x}/{self.y}"
                             if self.z is not None else None),
        )


TileInput = Annotated[Union[str, TileSpec], Field(description="tile as 'z/x/y', a key string, or an object")]


class TileFaultOverrideSpec(BaseModel):
    query: FaultScriptSpec | None = None
    storage: FaultScriptSpec | None = None


class BatchRequest(BaseModel):
    """A concurrent batch of tile drill jobs with all tuning knobs."""

    tiles: list[TileInput] = Field(min_length=1, max_length=512)

    # Operator concurrency when dispatching the batch itself.
    concurrency: int = Field(16, ge=1, le=256)

    # Two layer timeouts (milliseconds, per single attempt).
    query_timeout_ms: float = Field(1500.0, ge=1, le=600_000)
    storage_timeout_ms: float = Field(1200.0, ge=1, le=600_000)

    # Per-request (per tile) total deadline.
    deadline_ms: float = Field(8000.0, ge=1, le=600_000)

    # ONE shared retry quota for both layers.  The first attempt of each
    # layer is free; every later dispatch at either layer spends one token.
    retry_quota: int = Field(3, ge=0, le=100)

    # Storage concurrency cap (slots per batch).
    storage_concurrency: int = Field(4, ge=1, le=256)
    slot_full_policy: Literal["wait", "congest"] = "wait"
    slot_wait_ms: float = Field(2000.0, ge=0, le=600_000)

    # Global fault scripts applied to every tile unless overridden.
    query_fault: FaultScriptSpec = Field(default_factory=FaultScriptSpec)
    storage_fault: FaultScriptSpec = Field(default_factory=FaultScriptSpec)

    # Per-tile overrides keyed by tile id (the id you assign, or z/x/y).
    tile_faults: dict[str, TileFaultOverrideSpec] = Field(default_factory=dict)

    seed: int | None = None

    def to_config(self) -> DrillConfig:
        overrides: dict[str, TileFaultOverrides] = {}
        for tile_id, spec in self.tile_faults.items():
            overrides[tile_id] = TileFaultOverrides(
                query=spec.query.to_script() if spec.query else None,
                storage=spec.storage.to_script() if spec.storage else None,
            )
        return DrillConfig(
            query_timeout_ms=self.query_timeout_ms,
            storage_timeout_ms=self.storage_timeout_ms,
            deadline_ms=self.deadline_ms,
            retry_quota=self.retry_quota,
            storage_concurrency=self.storage_concurrency,
            batch_concurrency=self.concurrency,
            slot_full_policy=self.slot_full_policy,
            slot_wait_ms=self.slot_wait_ms,
            query_fault=self.query_fault.to_script(),
            storage_fault=self.storage_fault.to_script(),
            tile_faults=overrides,
            seed=self.seed,
        )

    def to_jobs(self) -> list[TileJob]:
        jobs: list[TileJob] = []
        for index, raw in enumerate(self.tiles):
            if isinstance(raw, str):
                text = raw.strip()
                parts = text.strip("/").split("/")
                if len(parts) == 3 and all(p.isdigit() for p in parts):
                    z, x, y = (int(p) for p in parts)
                    jobs.append(TileJob(tile_id=text, z=z, x=x, y=y,
                                        key=f"{z}/{x}/{y}"))
                else:
                    jobs.append(TileJob(tile_id=text, key=text))
            else:
                jobs.append(raw.to_job(index))
        return jobs


class EventOut(BaseModel):
    t_ms: float
    phase: str
    kind: str
    attempt: int | None = None
    charged: int = 0
    detail: str = ""
    # Resolved fault-script behaviour for dispatch events: the deterministic
    # delay actually adopted for this (tile position, layer, attempt) and the
    # script outcome type.  Lets replay tooling correlate drill events with the
    # storage service's executed-attempt log.
    delay_ms: float | None = None
    outcome: str | None = None


class TileResultOut(BaseModel):
    tile_id: str
    tile: dict[str, Any]
    status: Literal["ok", "failed"]
    reason: str | None = None
    failed_layer: str | None = None
    message: str
    query_attempts: int
    storage_attempts: int
    quota_limit: int
    quota_charged: int
    quota_remaining: int
    retry_blocked_reason: str | None = None
    elapsed_ms: float
    deadline_ms: float
    late_responses: int
    tile_data: dict[str, Any] | None = None
    events: list[EventOut] = Field(default_factory=list)


class BatchResponseOut(BaseModel):
    batch_id: str
    created_at: float
    elapsed_ms: float
    total: int
    ok: int
    failed: int
    batch_concurrency: int
    storage_concurrency: int
    slot_full_policy: str
    pool_peak_in_use: int
    pool_in_use_at_return: int
    config: dict[str, Any]
    results: list[TileResultOut]
