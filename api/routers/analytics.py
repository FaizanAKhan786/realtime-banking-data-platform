"""Banking business intelligence and analytical endpoints."""

from __future__ import annotations

from fastapi import APIRouter, Depends, Query

from api.dependencies.auth import get_cache
from api.schemas.responses import (
    BranchPerformanceItem,
    CurrencyTotal,
    DailyVolumeItem,
    GeographyItem,
    HourlyVolumeItem,
    OverviewResponse,
    PaymentChannelItem,
    SegmentItem,
    TopMerchantItem,
    TransactionStatusItem,
)
from api.services.analytics_service import BankingAnalyticsService
from config.settings import Settings, get_settings
from storage.redis.cache import AnalyticsCache

router = APIRouter(prefix="/api/v1/analytics", tags=["analytics"])


def get_service(
    settings: Settings = Depends(get_settings),
    cache: AnalyticsCache = Depends(get_cache),
) -> BankingAnalyticsService:
    return BankingAnalyticsService(settings=settings, cache=cache)


@router.get("/overview", response_model=OverviewResponse)
def overview(
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    svc: BankingAnalyticsService = Depends(get_service),
) -> dict:
    return svc.get_overview(start_date=start_date, end_date=end_date)


@router.get("/daily-volume", response_model=list[DailyVolumeItem])
def daily_volume(
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    svc: BankingAnalyticsService = Depends(get_service),
) -> list[dict]:
    return svc.get_daily_volume(start_date=start_date, end_date=end_date)


@router.get("/hourly-volume", response_model=list[HourlyVolumeItem])
def hourly_volume(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_hourly_volume()


@router.get("/top-merchants", response_model=list[TopMerchantItem])
def top_merchants(
    limit: int = Query(default=10, ge=1, le=50),
    svc: BankingAnalyticsService = Depends(get_service),
) -> list[dict]:
    return svc.get_top_merchants(limit=limit)


@router.get("/branch-performance", response_model=list[BranchPerformanceItem])
def branch_performance(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_branch_performance()


@router.get("/payment-channels", response_model=list[PaymentChannelItem])
def payment_channels(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_payment_channels()


@router.get("/currency-summary", response_model=list[CurrencyTotal])
def currency_summary(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_currency_summary()


@router.get("/transaction-status", response_model=list[TransactionStatusItem])
def transaction_status(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_transaction_status()


@router.get("/customer-segments", response_model=list[SegmentItem])
def customer_segments(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_customer_segments()


@router.get("/geography", response_model=list[GeographyItem])
def geography(svc: BankingAnalyticsService = Depends(get_service)) -> list[dict]:
    return svc.get_geography()
