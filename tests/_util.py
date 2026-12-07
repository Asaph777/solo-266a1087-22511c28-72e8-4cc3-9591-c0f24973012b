"""Shared test helpers."""

from __future__ import annotations

import asyncio
from typing import Any

from app.common.faults import FaultScript
from app.drill.engine import DrillConfig, DrillEngine
from app.drill.layers import TileJob
from app.drill.metrics import DrillMetrics


def script(**kw: Any) -> FaultScript:
    return FaultScript.from_dict(kw)


def make_config(**overrides: Any) -> DrillConfig:
    defaults: dict[str, Any] = dict(
        query_timeout_ms=1000.0,
        storage_timeout_ms=1000.0,
        deadline_ms=5000.0,
        retry_quota=3,
        storage_concurrency=4,
        batch_concurrency=16,
        slot_full_policy="wait",
        slot_wait_ms=2000.0,
        query_fault=FaultScript(),
        storage_fault=FaultScript(),
    )
    defaults.update(overrides)
    return DrillConfig(**defaults)


def tile(tile_id: str = "t", key: str | None = None, **coord: Any) -> TileJob:
    return TileJob(tile_id=tile_id, key=key or tile_id, **coord)


async def run_batch_async(cfg: DrillConfig, jobs: list[TileJob],
                           engine: DrillEngine | None = None
                           ) -> tuple[dict, DrillEngine]:
    eng = engine or DrillEngine(metrics=DrillMetrics())
    report = await eng.run_batch(cfg, jobs)
    return report, eng


def run_batch(cfg: DrillConfig, jobs: list[TileJob],
              engine: DrillEngine | None = None) -> tuple[dict, DrillEngine]:
    return asyncio.run(run_batch_async(cfg, jobs, engine))


def result_by_id(report: dict, tile_id: str) -> dict:
    for r in report["results"]:
        if r["tile_id"] == tile_id:
            return r
    raise KeyError(tile_id)
