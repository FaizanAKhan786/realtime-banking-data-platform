# System Architecture

![System Architecture](diagrams/system-architecture.svg)

## End-to-End Pipeline Topology
The **Real-Time Banking Transaction Processing & CDC Platform** implements a decoupled, event-driven medallion architecture:

1. **Synthetic Data & OLTP Ingestion**: `generators/cli.py` and `generators/stream.py` generate deterministic synthetic banking operations across 13 normalized tables with balanced double-entry accounting (`DEBIT = CREDIT`) using `NUMERIC(18,4)` precision (`Decimal`) and idempotency keys.
2. **PostgreSQL 16 Operational Ledger**: Enforces referential integrity, range partitioning on `transactions` and `audit_events`, composite/partial indexes, `REPLICA IDENTITY FULL`, and a dedicated `banking_cdc_pub` logical replication publication (`pgoutput`).
3. **Debezium Change Data Capture**: Kafka Connect + Debezium PostgreSQL Connector (`2.7.3.Final`) captures snapshots (`r`), inserts (`c`), updates (`u`), and deletes (`d`) with Kafka tombstones (`value=None`) and transaction metadata.
4. **Apache Kafka (KRaft) & Schema Registry**: Runs ZooKeeper-free KRaft quorum across 10 partitioned topics with LZ4 compression, per-customer/account partition keys for causal ordering, Avro serialization, BACKWARD-compatible schema evolution (`v1` -> `v2`), and dead-letter queues (`banking.transactions.dlq`).
5. **Spark Structured Streaming & Delta Lake**: Consumes CDC envelopes into immutable **Bronze** Delta tables, validates & deduplicates by `(updated_at, cdc_lsn)` via idempotent `MERGE INTO` into **Silver** (preventing stale out-of-order overwrites and preserving soft deletes), and aggregates **Gold** tumbling (1-hour) and sliding (5-min/1-min) windows.
6. **Analytical Serving & Caching**: ClickHouse (`ReplacingMergeTree(updated_at)` + `SummingMergeTree` Materialized Views) in Docker Mode and DuckDB Star Schema (SCD Type 1 & SCD Type 2) in Lightweight Local Mode, accelerated by Redis cache-aside with TTL and hit/miss instrumentation.
7. **Orchestration, Governance, Serving & Observability**: 8 Apache Airflow / MWAA DAGs + EventBridge/SQS/Lambda/Step Functions event-driven triggers handle reconciliation, backfills, **52-rule** DQ monitoring, Lake Formation RBAC, DLQ reprocessing, and Delta Lake compaction; FastAPI serves REST + WebSocket/SSE endpoints (including per-transaction validation & lineage drill-down) to the 6-page React dashboard; Prometheus + CloudWatch EMF power 4 provisioned Grafana dashboards.
8. **Modular AWS Target Architecture**: Parameterized Terraform (`infrastructure/terraform/modules/*`) provisions VPC, KMS/IAM/Secrets Manager, S3 lakehouse lifecycle tiers, RDS PostgreSQL 16 CDC parameter groups, MSK, EMR Serverless, Glue Catalog/Jobs, Redshift Serverless (via `_delta_log` consistent COPY manifests & `dbt-redshift`), Athena SQL, Lake Formation, MWAA, and Budget guardrails — all paid cloud workloads default to `enabled = false` until explicitly authorized.

## Three Execution Modes
- **Lightweight Local Mode**: Native Python, Java 17, Hadoop 3.3.6, PySpark + Delta Lake, SQLite/DuckDB, FastAPI, and React Vite (validated on Windows 11 where Docker Desktop virtualization is disabled).
- **Full Docker Mode**: Multi-profile `docker-compose.yml` (`core`, `streaming`, `analytics`, `monitoring`, `orchestration`, `app`, `full`).
- **GitHub Actions Integration Mode**: Linux CI runners executing PostgreSQL 16, Redis, ClickHouse, Spark, and Vite build/tests.
