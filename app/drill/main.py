"""FastAPI application: the on-call tile retry fault-drill console."""

from __future__ import annotations

import os
from collections import deque
from contextlib import asynccontextmanager
from pathlib import Path
from typing import Any

import httpx
from fastapi import FastAPI
from fastapi.responses import HTMLResponse, JSONResponse

from .. import __version__
from .engine import (
    REASON_CONGESTED,
    REASON_DEADLINE,
    REASON_QUERY_PERMANENT,
    REASON_QUERY_TIMEOUT,
    REASON_QUOTA_EXHAUSTED,
    REASON_SLOT_WAIT,
    REASON_STORAGE_PERMANENT,
    REASON_STORAGE_TIMEOUT,
    DrillEngine,
)
from .layers import HttpStorageBackend, StorageLayerSim
from .metrics import DrillMetrics
from .schemas import BatchRequest, BatchResponseOut

STATIC_INDEX = Path(__file__).resolve().parent / "static" / "index.html"

REASON_CATALOG: list[dict[str, str]] = [
    {"reason": "ok", "meaning": "至少有一层在额度/时限内成功返回瓦片"},
    {"reason": REASON_QUERY_TIMEOUT, "meaning": "查询服务层单次尝试超过 query_timeout_ms"},
    {"reason": "query_transient_error", "meaning": "查询服务层返回临时错误（可重试）"},
    {"reason": REASON_QUERY_PERMANENT, "meaning": "查询服务层返回不可重试错误，立即终止"},
    {"reason": REASON_STORAGE_TIMEOUT, "meaning": "对象存储单次读取超过 storage_timeout_ms"},
    {"reason": "storage_transient_error", "meaning": "对象存储返回临时错误（可重试）"},
    {"reason": REASON_STORAGE_PERMANENT, "meaning": "对象存储返回不可重试错误，立即终止"},
    {"reason": REASON_QUOTA_EXHAUSTED, "meaning": "任一层第 2 次发出时共享重试额度已扣完"},
    {"reason": REASON_DEADLINE, "meaning": "单笔总时限 deadline_ms 已到，不再发出新调用"},
    {"reason": REASON_CONGESTED, "meaning": "存储名额暂满且策略为 congest，立即报拥塞"},
    {"reason": REASON_SLOT_WAIT, "meaning": "存储名额暂满，在 slot_wait_ms 内等待未果"},
]

QUOTA_RULE = (
    "同一笔瓦片请求只有一份共享重试额度 retry_quota：查询层与存储层各自的首次发出"
    "不扣额度；任一层从第 2 次发出起，每次都从这同一份额度扣 1。"
    "额度不足时不再发出新调用，该笔以 retry_quota_exhausted 结束。"
)


def create_app(
    storage_backend: str | None = None,
    storage_url: str | None = None,
) -> FastAPI:
    mode = (storage_backend or os.getenv("STORAGE_BACKEND", "inprocess")).lower()

    app = FastAPI(
        title="地图瓦片重试故障演练台",
        version=__version__,
        description=(
            "并发演练地图瓦片查询链路：查询服务层 + 对象存储层，"
            "支持两层超时、单笔总时限、两层共享重试额度、存储并发上限、"
            "两层慢响应/临时出错注入、迟到应答与名额真实释放观测。"
        ),
    )

    metrics = DrillMetrics()
    engine = DrillEngine(storage_layer=StorageLayerSim(), metrics=metrics)
    history: deque[dict[str, Any]] = deque(maxlen=50)

    app.state.engine = engine
    app.state.metrics = metrics
    app.state.history = history
    app.state.storage_mode = mode

    @asynccontextmanager
    async def lifespan(_app: FastAPI):
        http_client: httpx.AsyncClient | None = None
        if mode == "http":
            # timeout=None: the drill engine owns per-attempt timeouts and
            # deliberately keeps detached calls alive past the race timeout.
            http_client = httpx.AsyncClient(timeout=None)
            url = storage_url or os.getenv(
                "STORAGE_URL", "http://storage-sim:8001"
            )
            engine.storage_layer = HttpStorageBackend(http_client, url)
        yield
        if http_client is not None:
            await http_client.aclose()

    app.router.lifespan_context = lifespan

    @app.get("/healthz", tags=["meta"], summary="健康检查")
    async def healthz() -> dict[str, Any]:
        return {
            "status": "ok",
            "service": "tile-drill",
            "version": __version__,
            "storage_backend": app.state.storage_mode,
        }

    @app.get("/api/meta", tags=["meta"], summary="参数与原因码说明")
    async def meta() -> dict[str, Any]:
        return {
            "quota_rule": QUOTA_RULE,
            "reason_catalog": REASON_CATALOG,
            "defaults": {
                "query_timeout_ms": 1500,
                "storage_timeout_ms": 1200,
                "deadline_ms": 8000,
                "retry_quota": 3,
                "storage_concurrency": 4,
                "concurrency": 16,
                "slot_full_policy": "wait",
                "slot_wait_ms": 2000,
            },
            "fault_script_fields": [
                "delay_ms", "jitter_ms", "fail_times", "fail_kind",
                "fail_delay_ms", "error_status", "error_message", "sequence",
            ],
        }

    @app.post(
        "/api/drill/batch",
        response_model=BatchResponseOut,
        tags=["drill"],
        summary="并发执行一批瓦片演练",
    )
    async def create_batch(request: BatchRequest) -> dict[str, Any]:
        cfg = request.to_config()
        jobs = request.to_jobs()
        report = await app.state.engine.run_batch(cfg, jobs)
        history.append(report)
        return report

    @app.get("/api/drill/history", tags=["drill"], summary="最近批次摘要")
    async def list_history() -> dict[str, Any]:
        items = [
            {
                "batch_id": r["batch_id"],
                "created_at": r["created_at"],
                "elapsed_ms": r["elapsed_ms"],
                "total": r["total"],
                "ok": r["ok"],
                "failed": r["failed"],
                "storage_concurrency": r["storage_concurrency"],
                "slot_full_policy": r["slot_full_policy"],
                "pool_peak_in_use": r["pool_peak_in_use"],
            }
            for r in history
        ]
        return {"batches": list(reversed(items))}

    @app.get(
        "/api/drill/batches/{batch_id}",
        tags=["drill"],
        summary="按 batch_id 取回完整批次结果（含时间线）",
    )
    async def get_batch(batch_id: str) -> dict[str, Any]:
        for report in history:
            if report["batch_id"] == batch_id:
                return report
        # Returning a Response instance bypasses response serialization.
        return JSONResponse(
            status_code=404,
            content={"error": "batch_not_found", "batch_id": batch_id},
        )  # type: ignore[return-value]

    @app.get("/api/drill/metrics", tags=["drill"], summary="两层实发/名额/迟到应答计数")
    async def get_metrics() -> dict[str, Any]:
        return metrics.snapshot()

    @app.get("/", include_in_schema=False)
    @app.get("/console", include_in_schema=False)
    async def console() -> HTMLResponse:
        return HTMLResponse(STATIC_INDEX.read_text(encoding="utf-8"))

    @app.get("/favicon.ico", include_in_schema=False)
    async def favicon() -> JSONResponse:
        return JSONResponse(status_code=204, content=None)

    return app


# Module-level app used by uvicorn: ``uvicorn app.drill.main:app``.
app = create_app()
