# Implementation Plan — Real-Time Banking Transaction Processing & CDC Platform

## Execution Strategy
Continuous, modular delivery across 10 engineering phases in one continuous session, with dual-mode runtime support:
1. **Lightweight Local Mode** (Windows 11 native): Python 3.12, OpenJDK 17, Hadoop 3.3.6 WinUtils, PySpark 3.5.3 + Delta Lake 3.2.1, SQLite/DuckDB local analytical engines, FastAPI, React + TypeScript + Vite dashboard.
2. **Full Docker Mode** (Docker Compose profiles): PostgreSQL 16 (logical replication), Debezium Connect 2.7, Kafka 3.8 KRaft, Confluent Schema Registry 7.7, Spark Structured Streaming + Delta Lake on MinIO, ClickHouse 24.8, Redis 7.4, Airflow 2.10, Prometheus, Grafana, FastAPI, React Nginx.
3. **GitHub Actions Integration Mode** (Ubuntu Linux runners): Automated lightweight lint/unit/frontend CI + heavy containerized PostgreSQL/Kafka/Spark/ClickHouse/Redis integration CI.

## Phases
- **Phase 1**: Environment verification, dependency pinning, compatibility matrix, tracking ledgers.
- **Phase 2**: PostgreSQL 16 normalized 13-table banking schema, Alembic migrations, double-entry accounting invariants, composite/partial indexes, partitioning, logical replication setup, ERD.
- **Phase 3**: Deterministic synthetic banking data generator (`generators/cli.py`, `generators/stream.py`) supporting 10K to 50M profiles, GCC + global currencies, realistic temporal & anomaly injection.
- **Phase 4**: Debezium CDC connector configs, Kafka KRaft topic provisioning, Avro schemas + evolution compatibility, tombstone & DLQ routing, deterministic CDC bridge/replay.
- **Phase 5**: Spark Structured Streaming Bronze/Silver/Gold pipelines (Avro/CDC parsing, watermarking, deduplication, tumbling/sliding windows, stream-static joins, Delta MERGE INTO & time travel) + ClickHouse DDL/analytics + Redis cache layer.
- **Phase 6**: 30+ advanced SQL analytical queries, star schema (SCD Type 1 & Type 2), EXPLAIN ANALYZE query optimization benchmarks, 35-rule Data Quality & Governance framework, 8 Airflow DAGs.
- **Phase 7**: FastAPI REST + WebSocket/SSE service, Prometheus metrics, 4 provisioned Grafana JSON dashboards + alert rules.
- **Phase 8**: 6-page React + TypeScript + Tailwind + Recharts + Lucide dashboard wired to live FastAPI endpoints, visually verified with screenshots.
- **Phase 9**: Multi-profile Docker Compose, Terraform cloud IaC, one-command PowerShell & bash entrypoints, GitHub Actions CI workflows.
- **Phase 10**: Benchmarks (10K, 100K, 1M), failure recovery tests, 80%+ Python test coverage, 14+ architecture docs, 75+ interview Q&A, 5-persona review, GitHub push & `v1.0.0` release.
