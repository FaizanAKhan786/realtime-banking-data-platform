# Data Modeling & Warehousing

## Star Schema & SCD Strategy ([warehouse_scd.py](../analytics/warehouse_scd.py))
- **Fact Table**: `fact_transactions` joined to surrogate keys (`date_sk`, `customer_sk`, `account_sk`, `branch_sk`, `merchant_sk`).
- **SCD Type 1 (`dim_branch`, `dim_merchant`, `dim_account_scd1`)**: In-place upsert (`INSERT OR REPLACE` / `ReplacingMergeTree`) for operational attributes where historical snapshots are not required.
- **SCD Type 2 (`dim_customer_scd2`)**: Tracks historical changes to `segment`, `risk_tier`, `city`, `country`, and `kyc_status` using deterministic `row_hash`, `valid_from`, `valid_to`, and `is_current` flags.

## ClickHouse Engines ([01_init_clickhouse.sql](../storage/clickhouse/01_init_clickhouse.sql))
- `fact_transactions`: `ReplacingMergeTree(updated_at)` partitioned by `toYYYYMM(event_time)` and ordered by `(currency, event_time, transaction_id)`.
- Materialized Views (`SummingMergeTree`) automatically maintain `hourly_transaction_summary`, `daily_financial_summary`, `merchant_performance`, and `payment_channel_analytics`.

## 54 Analytical Queries ([01_analytical_queries.sql](../analytics/queries/01_analytical_queries.sql) & [02_warehouse_and_aws_queries.sql](../analytics/queries/02_warehouse_and_aws_queries.sql))
Includes CTEs, recursive CTEs (calendar & hourly gap-filling spines), window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`, `NTILE`, `FIRST_VALUE`, `PERCENT_RANK`), running totals, 7-day rolling averages, MoM growth, cohort retention, velocity anomaly detection, and double-entry ledger balance verification.
