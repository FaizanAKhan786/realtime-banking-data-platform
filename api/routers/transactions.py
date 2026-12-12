"""Transactions query, detail inspection, and CSV export endpoints."""

from __future__ import annotations

import csv
import io

from fastapi import APIRouter, Depends, HTTPException, Query, Response

from api.dependencies.auth import get_cache
from api.schemas.responses import PaginatedTransactionsResponse, TransactionDetailResponse
from api.services.analytics_service import BankingAnalyticsService
from config.settings import Settings, get_settings
from storage.redis.cache import AnalyticsCache

router = APIRouter(prefix="/api/v1/transactions", tags=["transactions"])


def get_service(
    settings: Settings = Depends(get_settings),
    cache: AnalyticsCache = Depends(get_cache),
) -> BankingAnalyticsService:
    return BankingAnalyticsService(settings=settings, cache=cache)


@router.get("", response_model=PaginatedTransactionsResponse)
def list_transactions(
    page: int = Query(default=1, ge=1),
    page_size: int = Query(default=20, ge=1, le=200),
    sort_by: str = Query(default="event_time"),
    sort_dir: str = Query(default="desc"),
    currency: str | None = Query(default=None),
    status: str | None = Query(default=None),
    transaction_type: str | None = Query(default=None),
    channel: str | None = Query(default=None),
    search: str | None = Query(default=None),
    start_date: str | None = Query(default=None),
    end_date: str | None = Query(default=None),
    svc: BankingAnalyticsService = Depends(get_service),
) -> dict:
    return svc.list_transactions(
        page=page,
        page_size=page_size,
        sort_by=sort_by,
        sort_dir=sort_dir,
        currency=currency,
        status=status,
        transaction_type=transaction_type,
        channel=channel,
        search=search,
        start_date=start_date,
        end_date=end_date,
    )


@router.get("/export/csv")
def export_transactions_csv(
    currency: str | None = Query(default=None),
    status: str | None = Query(default=None),
    transaction_type: str | None = Query(default=None),
    limit: int = Query(default=500, ge=1, le=5000),
    svc: BankingAnalyticsService = Depends(get_service),
) -> Response:
    data = svc.list_transactions(
        page=1,
        page_size=limit,
        currency=currency,
        status=status,
        transaction_type=transaction_type,
    )
    buf = io.StringIO()
    fieldnames = [
        "transaction_id",
        "reference_number",
        "customer_id",
        "masked_source_account",
        "masked_destination_account",
        "transaction_type",
        "channel",
        "currency",
        "amount",
        "fee_amount",
        "usd_equivalent_amount",
        "status",
        "event_time",
    ]
    writer = csv.DictWriter(buf, fieldnames=fieldnames)
    writer.writeheader()
    for row in data["items"]:
        writer.writerow(row)
    return Response(
        content=buf.getvalue(),
        media_type="text/csv",
        headers={"Content-Disposition": "attachment; filename=banking_transactions_export.csv"},
    )


@router.get("/{transaction_id}", response_model=TransactionDetailResponse)
def get_transaction(
    transaction_id: str,
    svc: BankingAnalyticsService = Depends(get_service),
) -> dict:
    detail = svc.get_transaction_detail(transaction_id)
    if detail is None:
        raise HTTPException(
            status_code=404,
            detail={"error": "not_found", "message": f"Transaction {transaction_id} not found."},
        )
    return detail
