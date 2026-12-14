"""Data quality, pipeline status, and financial reconciliation endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends

from api.dependencies.auth import get_cache, require_api_key
from api.schemas.responses import (
    DataQualityResponse,
    PipelineStatusResponse,
    ReconciliationResponse,
)
from api.services.analytics_service import BankingAnalyticsService
from config.settings import Settings, get_settings
from quality.framework import DataQualityEngine
from storage.redis.cache import AnalyticsCache

router = APIRouter(prefix="/api/v1", tags=["governance"])


def get_service(
    settings: Settings = Depends(get_settings),
    cache: AnalyticsCache = Depends(get_cache),
) -> BankingAnalyticsService:
    return BankingAnalyticsService(settings=settings, cache=cache)


@router.get("/data-quality", response_model=DataQualityResponse)
def data_quality(svc: BankingAnalyticsService = Depends(get_service)) -> dict:
    return svc.get_data_quality_summary()


@router.post("/data-quality/run", dependencies=[Depends(require_api_key)])
def trigger_data_quality(settings: Settings = Depends(get_settings)) -> dict:
    engine = DataQualityEngine(
        db_path=settings.local_duckdb_path,
        quarantine_dir=settings.quarantine_base_path,
    )
    return engine.run_all_rules()


@router.get("/pipeline-status", response_model=PipelineStatusResponse)
def pipeline_status(svc: BankingAnalyticsService = Depends(get_service)) -> dict:
    return svc.get_pipeline_status()


@router.get("/reconciliation", response_model=ReconciliationResponse)
def reconciliation(svc: BankingAnalyticsService = Depends(get_service)) -> dict:
    return svc.get_reconciliation()


@router.post(
    "/reconciliation/run",
    response_model=ReconciliationResponse,
    dependencies=[Depends(require_api_key)],
)
def trigger_reconciliation(svc: BankingAnalyticsService = Depends(get_service)) -> dict:
    return svc.get_reconciliation()


@router.get("/lineage")
def lineage_overview(svc: BankingAnalyticsService = Depends(get_service)) -> dict:
    return svc.get_lineage_overview()


@router.get("/failure-recovery")
def failure_recovery_summary(svc: BankingAnalyticsService = Depends(get_service)) -> dict:
    return svc.get_failure_recovery_summary()


@router.get("/analytics/account-reconciliation")
def account_reconciliation(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_account_reconciliation()
