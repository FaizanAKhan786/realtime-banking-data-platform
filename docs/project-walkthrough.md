# Project Walkthrough (60-Second, 5-Minute & 15-Minute Scripts)

## 60-Second Recruiter Introduction
> "I built an independent portfolio project—a Real-Time Banking Transaction Processing and Change Data Capture Platform—using synthetic GCC and international multi-currency banking data. It captures operational transactions from a 13-table PostgreSQL double-entry ledger via Debezium CDC into Kafka KRaft with Avro schemas, processes them through Spark Structured Streaming into Bronze, Silver, and Gold Delta Lake tables with out-of-order and duplicate protection, and serves live analytics via ClickHouse/DuckDB, Redis, FastAPI, and a 6-page React TypeScript dashboard—backed by 35 automated data quality rules, 8 Airflow DAGs, Prometheus/Grafana monitoring, and automated CI."

## 5-Minute Project Explanation
1. **Operational Integrity**: Explain the 13-table schema, `NUMERIC(18,4)` / `Decimal` enforcement (zero floats), idempotency keys, and balanced `DEBIT = CREDIT` double-entry legs.
2. **Real-Time CDC & Kafka**: Walk through PostgreSQL WAL `pgoutput` logical replication, `REPLICA IDENTITY FULL`, delete tombstones, KRaft topics keyed by `customer_id`, and BACKWARD-compatible Avro schema evolution.
3. **Spark & Delta Lake Medallion**: Explain Bronze raw archive, Silver `MERGE INTO` with `(updated_at, cdc_lsn)` monotonicity guard, and Gold 1h tumbling / 5m sliding windows with 15-minute event-time watermarking.
4. **Data Warehousing & Quality**: Highlight Star Schema (`SCD Type 1` + `SCD Type 2`), 32 analytical SQL queries, and the 35-rule Data Quality & Quarantine framework.
5. **Serving & Observability**: Show the FastAPI REST/WebSocket service, Redis cache-aside, 6-page React dashboard, and Prometheus/Grafana monitoring.

## 15-Minute Technical Interview Deep-Dive Agenda
- **Minutes 0–3**: Business context & architecture overview (`docs/diagrams/system-architecture.svg`).
- **Minutes 3–6**: Ledger invariants (`database/ledger.py`), WAL CDC (`01_init_banking_oltp.sql`, `postgres-banking-cdc.json`), and Avro compatibility (`schemas/registry.py`).
- **Minutes 6–10**: Spark Structured Streaming checkpointing, watermarking, `MERGE INTO` late-arrival guard (`spark_jobs/streaming/pipeline.py`), and honest delivery semantics (at-least-once -> effectively-once).
- **Minutes 10–13**: Star Schema SCD2 (`analytics/warehouse_scd.py`), SQL optimization, 35 DQ rules (`quality/framework.py`), and Airflow reconciliation DAGs.
- **Minutes 13–15**: Failure recovery testing, benchmarks, trade-offs, and live dashboard walkthrough.
