# Amazon Redshift Serverless & Warehouse Optimization Guide

## 1. Architecture & Consistent Snapshot Ingestion
In `warehouse/redshift/02_copy_and_merge.sql` and `storage/delta/manifest_exporter.py`:
- **Never point Redshift `COPY` at a raw Delta directory** (`s3://bucket/silver/transactions/`), because Delta compaction, `MERGE INTO` rewrites, and `UPDATE` tombstones leave superseded `.parquet` files on S3 until `VACUUM` completes.
- Instead, `export_redshift_snapshot_manifest()` replays `_delta_log/*.json` (`add` minus `remove` actions) at an exact `versionAsOf` snapshot, validates `row_count` and exact `NUMERIC(24,4)` `usd_equivalent_amount` totals in Spark, and emits an atomic JSON `COPY MANIFEST` plus `etl_run_history` tracking.
- Staging tables use `TEMP` / `TRUNCATE` + idempotent `MERGE INTO` (keyed by `transaction_id` with LSN timestamp guard) inside an explicit Redshift transaction (`BEGIN; ... END;`).

## 2. Distribution Styles & Sort Keys (`DISTKEY` / `SORTKEY` / `DISTSTYLE`)
| Table | Recommended `DISTSTYLE` / `DISTKEY` | `SORTKEY` | Rationale |
|---|---|---|---|
| `dw_banking.fact_transactions` | `DISTKEY (customer_id)` | `COMPOUND SORTKEY (event_date, currency, status)` | Co-locates high-cardinality joins against `dim_customer` and prunes range scans over recent dates/currencies via zone maps. |
| `dw_banking.dim_customer` (SCD2) | `DISTSTYLE ALL` (small/mid) or `DISTKEY (customer_id)` | `COMPOUND SORTKEY (customer_id, effective_from)` | Eliminates network redistribution when joining against `fact_transactions`; fast range lookups for `as_of` SCD2 joins. |
| `dw_banking.dim_branch` / `dim_merchant` | `DISTSTYLE ALL` | `SORTKEY (branch_id)` / `(merchant_id)` | Broadcast copy on every slice for <100K-row dimensions removes cross-node shuffle. |
| `dw_banking.mv_daily_currency_summary` | `DISTSTYLE EVEN` or `AUTO` | `SORTKEY (summary_date, currency)` | Pre-aggregated summary for sub-second dashboard & BI reads. |

### When `DISTSTYLE AUTO` / `SORTKEY AUTO` is Preferable
For evolving multi-tenant analytics schemas where query access patterns shift or table sizes grow unpredictably (`10K` -> `100M+` rows), `DISTSTYLE AUTO` lets Redshift Advisor dynamically promote small tables from `EVEN` -> `ALL` and large fact tables to `KEY` distribution without manual table rebuilds (`ALTER TABLE ... ALTER DISTSTYLE`). For deterministic financial marts (`fact_transactions` joined consistently by `customer_id` and filtered by `event_date`), explicit `DISTKEY` + `COMPOUND SORTKEY` guarantees predictable execution plans.

## 3. Column Encoding & Execution Plans (`EXPLAIN`)
- Explicit `ENCODE AZ64` on `NUMERIC(18,4)` monetary columns and timestamps, `ENCODE ZSTD` on wide strings (`transaction_id`, `reference_number`, `failure_reason`), and RAW/BYTEDICT/AUTO on low-cardinality enums (`currency`, `channel`, `status`).
- Always leave sort keys unencoded (`RAW` implicitly handled by Redshift `CREATE TABLE` when `ENCODE AUTO` is used) for optimal binary search on zone maps.
- Inspect plans using `EXPLAIN SELECT ...`: verify `DS_DIST_NONE` on `fact_transactions JOIN dim_customer`, check zero `DS_BCAST_INNER` on large fact tables, and confirm Materialized View Auto-Rewrite hits `mv_daily_currency_summary`.

## 4. Verification Status
- **Configured & SQL-verified**: DDL, manifest exporter, `EXPLAIN`-ready queries, and dbt models (`dbt parse --target redshift` + full `dbt run`/`dbt test` parity verified locally on DuckDB `1.1.3`).
- **Cloud-only / Blocked locally**: Live AWS Redshift Serverless query timing is not claimed because no billable AWS Redshift cluster is provisioned in this session.
