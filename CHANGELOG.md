# Changelog

All notable changes to the **Real-Time Banking Transaction Processing & CDC Platform** are documented in this file.

## [1.0.0] - 2026-12-13
### Added
- 13-table normalized PostgreSQL 16 banking schema with monthly range partitioning, composite/partial/BRIN indexes, Alembic migrations, `REPLICA IDENTITY FULL`, `banking_cdc_pub` logical replication, and `NUMERIC(18,4)` double-entry `LedgerService` with idempotency keys.
- Deterministic Faker-based synthetic banking generator (`generators/cli.py`, `generators/stream.py`) supporting 10K to 50M profiles, 7 currencies (`QAR, AED, SAR, INR, USD, EUR, GBP`), realistic temporal/salary cycles, and controlled anomalies.
- Debezium PostgreSQL connector config, Kafka KRaft 10-topic topology, Confluent-framed Avro `v1`/`v2` schemas with `BACKWARD` compatibility verification, delete tombstones, and LSN offset checkpointing.
- Spark Structured Streaming `3.5.3` + Delta Lake `3.2.1` Medallion pipeline (`Bronze -> Silver MERGE INTO -> Gold` tumbling/sliding windows) with out-of-order LSN guard, DLQ quarantine, and Time Travel.
- ClickHouse `ReplacingMergeTree` + Materialized Views DDL, DuckDB local analytical warehouse, Star Schema (`SCD1` + `SCD2`), 32 analytical SQL queries, and `EXPLAIN ANALYZE` optimization benchmarks.
- 35-rule Data Quality & Governance framework with quarantine, lineage, PII masking verification, and source-to-target reconciliation.
- 8 Apache Airflow DAGs, FastAPI REST + WebSocket/SSE service, Redis cache-aside with in-memory fallback, Prometheus `/metrics` & alert rules, and 4 provisioned Grafana JSON dashboards.
- 6-page React 18 + TypeScript + Tailwind + Recharts + Lucide dashboard visually verified against live FastAPI data.
- Multi-profile `docker-compose.yml`, optional AWS Terraform IaC, one-command PowerShell & Linux scripts, GitHub Actions lightweight & integration CI workflows, 15 technical docs, 6 interview prep docs (78 Q&A), and multi-scale benchmark reports.
