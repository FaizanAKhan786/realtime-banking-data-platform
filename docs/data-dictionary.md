# Enterprise Banking Data Dictionary

## 1. Operational Source Tables (PostgreSQL 16 OLTP — 13 Tables)
| Table | Grain | Primary Key | Monetary Precision (`NUMERIC`) | PII / Classification |
|---|---|---|---|---|
| `branches` | 1 row per physical/virtual branch | `branch_id` | — | Internal (`swift_code`, `city`, `region`) |
| `customers` | 1 row per banking customer | `customer_id` | — | Confidential / Masked (`national_id_masked`, `email`, `phone` redacted in analytics) |
| `accounts` | 1 row per customer/treasury account | `account_id` | `current_balance`, `available_balance`, `daily_limit` `(18,4)` | Confidential (`account_number` masked `****XXXX` in API) |
| `merchants` | 1 row per merchant acquirer entity | `merchant_id` | `risk_score` `(5,2)` | Internal (`mcc`, `category`, `settlement_currency`) |
| `beneficiaries` | 1 row per external transfer payee | `beneficiary_id` | — | Confidential (`iban_or_account`) |
| `cards` | 1 row per debit/credit/prepaid card | `card_id` | — | PCI-Masked (`card_number_masked`, SHA-256 `card_number_hash`) |
| `loans` | 1 row per originated loan facility | `loan_id` | `principal_amount`, `outstanding_balance` `(18,4)` | Confidential |
| `loan_payments` | 1 row per loan installment payment | `loan_payment_id` | `principal_paid`, `interest_paid`, `total_paid` `(18,4)` | Internal financial |
| `exchange_rates` | 1 row per currency pair snapshot | `rate_id` | `rate` `(18,8)` | Public reference |
| `transactions` | 1 row per payment/transfer order | `transaction_id` | `amount`, `fee_amount`, `usd_equivalent_amount` `(18,4)` | Financial (`idempotency_key` unique) |
| `transaction_entries` | 2+ balanced DEBIT/CREDIT legs per tx | `entry_id` | `amount`, `balance_after` `(18,4)` | Ledger Core |
| `transaction_status_history` | 1 row per status transition | `history_id` | — | Audit Trail |
| `audit_events` | Immutable actor/entity action log | `audit_id` | — | Security Audit |

## 2. Lakehouse Medallion Layers (S3 / Delta Lake / Iceberg Demo)
- **Bronze (`bronze/transactions_cdc`)**: Immutable append-only raw CDC envelope records (`bronze_batch_id`, `op` in `c/u/d/r`, `source_lsn`, `ts_ms`, `payload_json`, `event_date`). Retains all raw redeliveries for deterministic replay.
- **Silver (`silver/transactions`)**: Schema-validated, deduplicated latest state per `transaction_id` maintained via atomic `MERGE INTO` guarded by `(event_ts > target.event_ts OR (event_ts == target.event_ts AND source_lsn >= target.source_lsn))`. Handles delete tombstones & soft deletes (`is_deleted`).
- **Gold (`gold/hourly_currency_metrics`, `gold/sliding_channel_metrics`)**: Windowed aggregations (`settled_volume_usd`, `tx_count`, `avg_ticket_usd`, `failed_count`) and Glue Redshift export manifests (`_redshift_manifest.json`).
- **Quarantine (`quarantine/spark_dlq`, `quarantined_transactions.jsonl`)**: Failed Avro/JSON contracts, negative amounts, unsupported currencies, and DQ rule violations tagged with `dq_failure_reasons`.

## 3. Dimensional Warehouse (`dbt_project/` DuckDB & Redshift Marts)
- **Dimensions**: `dim_customer` (SCD Type 2 from `snap_customers`), `dim_customer_scd1` (SCD Type 1), `dim_account`, `dim_branch`, `dim_merchant`, `dim_currency`, `dim_payment_channel`, `dim_date` (with `is_gcc_weekend` Fri/Sat flag).
- **Facts**: `fct_transactions` (incremental `delete+insert`, ledger-reconciled & as-of SCD2 customer attributes), `fct_account_balances`, `fct_loan_payments`, `fct_fees`, `fct_payment_failures`, `fct_exchange_rates`, `fct_refunds`.
