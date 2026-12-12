"""System health, readiness, and Prometheus metrics endpoints."""

from __future__ import annotations

from datetime import UTC, datetime

from fastapi import APIRouter, Depends, Response

from api.dependencies.auth import get_cache
from api.schemas.responses import HealthResponse
from config.settings import Settings, get_settings
from monitoring.metrics import render_prometheus_metrics
from storage.redis.cache import AnalyticsCache

router = APIRouter(tags=["system"])


@router.get("/health", response_model=HealthResponse)
def health(
    settings: Settings = Depends(get_settings),
    cache: AnalyticsCache = Depends(get_cache),
) -> HealthResponse:
    return HealthResponse(
        status="ok",
        service=settings.project_name,
        execution_mode=settings.execution_mode,
        timestamp_utc=datetime.now(UTC).isoformat(),
        components={
            "duckdb_exists": settings.local_duckdb_path.exists(),
            "delta_silver_exists": (
                settings.delta_base_path / "silver" / "transactions" / "_delta_log"
            ).exists(),
            "cache_backend": cache.backend_name,
        },
    )


@router.get("/ready")
def ready(settings: Settings = Depends(get_settings)) -> dict[str, str | bool]:
    duck_ready = settings.local_duckdb_path.exists()
    return {
        "ready": duck_ready,
        "execution_mode": settings.execution_mode,
        "status": "ready" if duck_ready else "awaiting_data_load",
    }


@router.get("/metrics")
def metrics() -> Response:
    payload, content_type = render_prometheus_metrics()
    return Response(content=payload, media_type=content_type)
