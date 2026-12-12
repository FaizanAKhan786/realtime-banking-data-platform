# System Design Interview Explanation

## Problem Statement
Design a real-time banking transaction processing and analytical platform capable of capturing every operational ledger mutation without polling the OLTP database, enforcing double-entry invariants, guaranteeing no stale overwrites or duplicate business rows under replay, and serving live operational analytics and data quality metrics with sub-second cached API latency.

## High-Level Architecture Walkthrough
1. **OLTP & Double-Entry Accounting (`PostgreSQL 16`)**:
   - Every transaction executes inside an atomic DB transaction (`with_for_update()` row locks in Postgres) and writes balanced `DEBIT`/`CREDIT` legs into `transaction_entries` using `NUMERIC(18,4)`.
   - `idempotency_key` unique constraints prevent duplicate transaction creation during client retries.
   - Monthly range partitioning on `transactions(event_time)` and `audit_events(occurred_at)` keeps active B-tree indexes compact.
2. **Zero-Polling CDC (`Debezium + Kafka Connect`)**:
   - Reads PostgreSQL WAL via `pgoutput` logical decoding (`banking_cdc_pub` with `publish_via_partition_root = true`).
   - `REPLICA IDENTITY FULL` ensures `before` and `after` images are preserved for updates/deletes; deletes emit Kafka tombstones (`value=None`) so compacted entity topics reclaim keys.
3. **Event Streaming & Schema Governance (`Kafka KRaft + Schema Registry + Avro`)**:
   - Keying `banking.public.transactions` by `customer_id` preserves per-customer causal ordering within each partition.
   - Schema Registry enforces `BACKWARD` compatibility (`v1` -> `v2` optional fields with defaults).
4. **Stream Processing & Lakehouse (`Spark Structured Streaming + Delta Lake`)**:
   - **Bronze**: Immutable raw CDC append log.
   - **Silver**: Validation splits bad events to DLQ (`quarantine/spark_dlq`), then idempotent `MERGE INTO` keyed on `transaction_id` updates rows ONLY when `(updated_at, cdc_lsn)` is strictly newer or equal—blocking out-of-order late updates from reverting newer state.
   - **Gold**: Event-time watermarking (`15 minutes`) with 1-hour tumbling currency windows and 5-minute/1-minute sliding channel windows.
5. **OLAP Serving, Caching & Batch Reconciliation**:
   - ClickHouse (`ReplacingMergeTree(updated_at)` + `SummingMergeTree` MVs) / DuckDB Star Schema (`SCD1` + `SCD2`) serves analytical queries, accelerated by Redis cache-aside (`60s` TTL).
   - Airflow runs 8 batch DAGs for daily reconciliation, 35-rule DQ monitoring, DLQ reprocessing, and Delta `OPTIMIZE`/`VACUUM`.
