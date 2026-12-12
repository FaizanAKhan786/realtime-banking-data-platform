# ATS-Friendly Resume Bullet Points

All bullets below reflect only verified implementations and measured benchmark outputs from this independent synthetic banking portfolio project:

- **Engineered a Real-Time Banking Transaction & CDC Platform** using PostgreSQL 16 (13 normalized tables, monthly partitioning, double-entry `NUMERIC(18,4)` ledger), Debezium `pgoutput` logical replication, Kafka KRaft with BACKWARD-compatible Avro schemas, and Spark Structured Streaming writing idempotent Delta Lake Bronze/Silver (`MERGE INTO` with LSN monotonicity guard) and Gold windowed aggregations.
- **Built an OLAP Analytics & Data Governance Stack** featuring ClickHouse (`ReplacingMergeTree` & Materialized Views) / DuckDB Star Schema (`SCD Type 1` & `SCD Type 2`), 32 analytical SQL queries achieving a **43.15x query speedup** (`113.45 ms` to `2.63 ms` at 1M transactions) via pre-aggregation, a **35-rule automated Data Quality & Quarantine framework**, and 8 Apache Airflow orchestration DAGs.
- **Delivered Production-Style Observability & Full-Stack Serving** with FastAPI (16+ REST & WebSocket/SSE endpoints, Redis cache-aside cutting 1M-row P95 read latency from `31.56 ms` to `0.13 ms`, Prometheus `/metrics`), 4 provisioned Grafana dashboards, a 6-page React + TypeScript + Recharts UI, and **90% Python test coverage** across unit, recovery, and Spark/Delta E2E suites.
