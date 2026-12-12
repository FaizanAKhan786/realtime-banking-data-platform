# FastAPI Analytics & Telemetry API Documentation

Interactive OpenAPI documentation is served at `/docs` (Swagger UI) and `/redoc`.

## System & Observability Endpoints
- `GET /health` — Service health, execution mode, DuckDB/Delta readiness, cache backend.
- `GET /ready` — Readiness probe indicating analytical store availability.
- `GET /metrics` — Prometheus exposition format (`banking_api_request_latency_seconds`, `banking_olap_query_duration_seconds`, `banking_redis_cache_hit_rate_pct`).

## Transactions Endpoints
- `GET /api/v1/transactions` — Paginated, sortable, filterable transactions (`currency`, `status`, `transaction_type`, `channel`, `search`, `start_date`, `end_date`) with masked account numbers.
- `GET /api/v1/transactions/{transaction_id}` — Detailed view including balanced double-entry ledger legs and status transition history.
- `GET /api/v1/transactions/export/csv` — Streaming CSV download.

## Business Analytics Endpoints
- `GET /api/v1/analytics/overview`
- `GET /api/v1/analytics/daily-volume`
- `GET /api/v1/analytics/hourly-volume`
- `GET /api/v1/analytics/top-merchants`
- `GET /api/v1/analytics/branch-performance`
- `GET /api/v1/analytics/payment-channels`
- `GET /api/v1/analytics/currency-summary`
- `GET /api/v1/analytics/transaction-status`
- `GET /api/v1/analytics/customer-segments`
- `GET /api/v1/analytics/geography`

## Governance, Pipeline & Streaming
- `GET /api/v1/data-quality` — Live score, 35-rule breakdown, quarantine samples, historical trend.
- `POST /api/v1/data-quality/run` — Protected (`X-API-Key` header required).
- `GET /api/v1/pipeline-status` — Component health, measured benchmark throughput/latency, cache hit/miss stats.
- `GET /api/v1/reconciliation` — Source-to-target count, USD volume, and ledger balance check.
- `POST /api/v1/reconciliation/run` — Protected (`X-API-Key` header required).
- `WS /ws/live-transactions` & `GET /api/v1/stream/events` — Real-time dashboard telemetry streams.
