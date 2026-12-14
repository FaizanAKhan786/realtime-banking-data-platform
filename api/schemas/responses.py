"""Pydantic v2 response contracts for the Real-Time Banking Analytics API."""

from __future__ import annotations

from typing import Any

from pydantic import BaseModel, Field


class HealthResponse(BaseModel):
    status: str
    service: str
    execution_mode: str
    timestamp_utc: str
    components: dict[str, Any]


class TransactionItem(BaseModel):
    transaction_id: str
    reference_number: str
    customer_id: str
    masked_source_account: str
    masked_destination_account: str
    transaction_type: str
    channel: str
    currency: str
    amount: str
    fee_amount: str
    usd_equivalent_amount: str
    status: str
    event_time: str


class PaginatedTransactionsResponse(BaseModel):
    total: int
    page: int
    page_size: int
    total_pages: int
    cache_hit: bool = False
    items: list[TransactionItem]


class LedgerEntryItem(BaseModel):
    entry_id: str
    account_masked: str
    entry_direction: str
    amount: str
    currency: str
    entry_sequence: int


class StatusHistoryItem(BaseModel):
    history_id: str
    previous_status: str | None
    new_status: str
    reason: str | None
    changed_by: str
    changed_at: str


class TransactionDetailResponse(BaseModel):
    transaction: TransactionItem
    branch_id: str
    merchant_id: str | None
    failure_reason: str | None
    settled_at: str | None
    ledger_entries: list[LedgerEntryItem]
    status_history: list[StatusHistoryItem]
    validation_checks: list[dict[str, Any]] = Field(default_factory=list)
    lineage_path: list[dict[str, str]] = Field(default_factory=list)


class CurrencyTotal(BaseModel):
    currency: str
    tx_count: int
    native_volume: str
    usd_volume: str


class OverviewResponse(BaseModel):
    total_transactions: int
    total_usd_volume: str
    active_customers: int
    transactions_per_second: float
    success_rate_pct: float
    failure_rate_pct: float
    currency_totals: list[CurrencyTotal]
    cache_hit: bool = False
    data_source: str


class DailyVolumeItem(BaseModel):
    date: str
    tx_count: int
    usd_volume: str
    settled_count: int
    failed_count: int


class HourlyVolumeItem(BaseModel):
    hour_utc: int
    tx_count: int
    usd_volume: str


class TopMerchantItem(BaseModel):
    merchant_id: str
    merchant_name: str
    category: str
    country: str
    tx_count: int
    usd_volume: str


class BranchPerformanceItem(BaseModel):
    branch_id: str
    branch_code: str
    branch_name: str
    country: str
    city: str
    tx_count: int
    usd_volume: str


class PaymentChannelItem(BaseModel):
    channel: str
    tx_count: int
    settled_count: int
    failed_count: int
    success_rate_pct: float
    usd_volume: str


class TransactionStatusItem(BaseModel):
    status: str
    tx_count: int
    share_pct: float
    usd_volume: str


class SegmentItem(BaseModel):
    segment: str
    customer_count: int
    tx_count: int
    usd_volume: str
    avg_ticket_usd: str


class GeographyItem(BaseModel):
    country: str
    city: str
    tx_count: int
    usd_volume: str


class DataQualityResponse(BaseModel):
    run_id: str | None
    executed_at: str | None
    score_formula: str
    overall_score_pct: float
    rules_evaluated: int
    rules_passed: int
    rules_failed: int
    total_violations: int
    quarantined_count: int
    quarantined_samples: list[dict[str, Any]]
    results: list[dict[str, Any]]
    history: list[dict[str, Any]]


class PipelineStatusResponse(BaseModel):
    execution_mode: str
    services: dict[str, dict[str, Any]]
    streaming_metrics: dict[str, Any]
    cache_stats: dict[str, Any]


class ReconciliationResponse(BaseModel):
    reconciliation_id: str
    executed_at: str
    status: str
    oltp_transaction_count: int
    warehouse_transaction_count: int
    count_discrepancy: int
    oltp_usd_volume: str
    warehouse_usd_volume: str
    usd_discrepancy: str
    ledger_imbalance_transactions: int
    note: str = Field(default="Verified against analytical store")
