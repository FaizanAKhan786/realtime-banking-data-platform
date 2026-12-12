<p align="center">
  <img src="docs/diagrams/banner.svg" alt="Real-Time Banking Transaction Processing & CDC Platform Banner" width="100%"/>
</p>

<h1 align="center">Real-Time Banking Transaction Processing &amp; CDC Platform</h1>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11%2B-3776AB?logo=python&logoColor=white" alt="Python"/>
  <img src="https://img.shields.io/badge/PostgreSQL-16%20Logical%20CDC-4169E1?logo=postgresql&logoColor=white" alt="PostgreSQL 16"/>
  <img src="https://img.shields.io/badge/Debezium-2.7.3-FF6600" alt="Debezium"/>
  <img src="https://img.shields.io/badge/Kafka-3.8%20KRaft-231F20?logo=apachekafka&logoColor=white" alt="Kafka KRaft"/>
  <img src="https://img.shields.io/badge/Spark-3.5.3%20Streaming-E25A1C?logo=apachespark&logoColor=white" alt="Spark"/>
  <img src="https://img.shields.io/badge/Delta%20Lake-3.2.1-00ADD8" alt="Delta Lake"/>
  <img src="https://img.shields.io/badge/ClickHouse-24.8-FFCC01?logo=clickhouse&logoColor=black" alt="ClickHouse"/>
  <img src="https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white" alt="FastAPI"/>
  <img src="https://img.shields.io/badge/React-18%20TypeScript-61DAFB?logo=react&logoColor=black" alt="React"/>
</p>

> **Synthetic Data Notice**: All customer, account, merchant, card, loan, and transaction records in this independent portfolio project are deterministically generated synthetic data (`seed=42`). No real banking networks, customer PII, or external financial services are connected.

---

## Project Overview & Business Problem

Modern retail and corporate banks across GCC and global corridors require sub-second visibility into multi-currency payment flows (`QAR`, `AED`, `SAR`, `INR`, `USD`, `EUR`, `GBP`) without adding polling load to transactional OLTP ledgers.

This platform solves that end-to-end by pairing a **13-table double-entry PostgreSQL 16 ledger** (`NUMERIC(18,4)` precision, idempotency keys, monthly range partitioning) with **Debezium `pgoutput` Change Data Capture**, **Apache Kafka (KRaft) + Avro Schema Registry**, **Spark Structured Streaming** into **Medallion Delta Lake (`Bronze -> Silver -> Gold`)**, **ClickHouse / DuckDB Star Schema (`SCD1` + `SCD2`)**, **Redis cache-aside**, **35 automated Data Quality rules**, **8 Apache Airflow DAGs**, **FastAPI**, a **6-page React TypeScript dashboard**, and **Prometheus + Grafana** observability.

## Actual Implementation & Verification Status

| Execution Mode | Status | Notes |
| --- | --- | --- |
| **Lightweight Local Mode (Windows 11)** | **VERIFIED** | Native Python 3.12, Java 17, Hadoop 3.3.6, PySpark 3.5.3 + Delta Lake 3.2.1, SQLite/DuckDB, FastAPI, React + Vite UI (all 6 pages visually inspected), 14/14 pytest tests passing at 90% coverage, 10K/100K/1M benchmarks executed. |
| **Full Docker Mode** | **CONFIGURED & VALIDATED** | `docker compose --profile full config --quiet` validated (`EXIT=0`). Local Docker Desktop engine on this host is blocked by `hasNoVirtualization: true`; containerized services execute in Linux Docker environments / GitHub Actions. |
| **GitHub Actions CI/CD** | **CONFIGURED** | Split workflows: `ci-lightweight.yml` (Ruff, unit/recovery tests, Vite build, Compose check) and `ci-integration.yml` (Postgres 16, Redis, ClickHouse, Spark E2E). |

---

## System Architecture

![System Architecture](docs/diagrams/system-architecture.svg)

- **Mermaid Architecture**: [docs/diagrams/system-architecture.mmd](docs/diagrams/system-architecture.mmd)
- **Data Flow Sequence**: [docs/diagrams/data-flow.mmd](docs/diagrams/data-flow.mmd)
- **Database ERD**: [docs/diagrams/banking-erd.mmd](docs/diagrams/banking-erd.mmd)

---

## Dashboard Screenshots (Captured from Running Services)

| Executive Overview | Data Quality & Reconciliation |
| :---: | :---: |
| ![Executive Overview](docs/screenshots/01_executive_overview.png) | ![Data Quality](docs/screenshots/04_data_quality.png) |

| Live Transactions & Ledger Drawer | Business Intelligence |
| :---: | :---: |
| ![Ledger Drawer](docs/screenshots/02b_ledger_drawer.png) | ![Business Intelligence](docs/screenshots/05_business_intelligence.png) |

| Streaming Analytics | Infrastructure Health |
| :---: | :---: |
| ![Streaming Analytics](docs/screenshots/03_streaming_analytics.png) | ![Infrastructure Health](docs/screenshots/06_infrastructure_health.png) |

---

## Repository Structure

```text
realtime-banking-data-platform/
├── .github/workflows/       # Split lightweight & containerized integration CI workflows
├── airflow/dags/            # 8 Apache Airflow DAGs (reconciliation, backfill, DQ, DLQ, Delta, SCD2)
├── analytics/               # Star Schema SCD1/SCD2 builder, 32 analytical SQL queries & views
├── api/                     # FastAPI REST + WebSocket/SSE service, auth, rate limit, schemas
├── benchmarks/              # Multi-scale load testing scripts, CSV/JSON results & charts
├── config/                  # Pydantic v2 settings & structlog JSON logging + PII masking
├── connectors/              # Debezium Postgres CDC config, Kafka KRaft topic admin & simulator
├── database/                # 13-table SQLAlchemy models, Alembic migrations, Postgres DDL & ledger
├── docker/                  # Dockerfiles (API, Spark, Frontend Nginx)
├── docs/                    # 14 architecture/ops docs, 6 interview prep docs, diagrams, screenshots
├── frontend/                # React 18 + TypeScript + Tailwind + Recharts + Lucide 6-page UI
├── generators/              # Deterministic Faker CLI & real-time CDC stream generator
├── infrastructure/terraform/# Optional AWS RDS PG16 CDC, S3 Delta Lakehouse & ElastiCache IaC
├── monitoring/              # Prometheus scrape/alert rules & 4 provisioned Grafana JSON dashboards
├── quality/                 # 35-rule Data Quality framework, quarantine, lineage & reconciliation
├── schemas/                 # Avro v1/v2 schemas & BACKWARD compatibility checker
├── scripts/                 # One-command PowerShell (.ps1) & Linux (.sh) entrypoints
├── spark_jobs/              # Spark Structured Streaming Bronze -> Silver MERGE -> Gold pipelines
├── storage/                 # Delta Lake manager, ClickHouse DDL/client, DuckDB OLAP, Redis cache
├── tests/                   # Unit, integration (Spark/Delta), recovery & E2E test suites
└── docker-compose.yml       # Multi-profile Compose (core, streaming, analytics, monitoring, full)
```

---

## Quickstart

### Prerequisites
- **Python**: `3.11+` (tested on `3.12.0`)
- **Java**: `OpenJDK 17` + Hadoop `winutils.exe` on Windows (`JAVA_HOME` / `HADOOP_HOME` in `.env`)
- **Node.js**: `20+` LTS (for React frontend build & Vitest)
- **Docker** *(optional)*: Docker Engine + Docker Compose v2 for Full Docker Mode

### Windows PowerShell (Lightweight Local Mode)
```powershell
.\scripts\setup.ps1
.\scripts\demo.ps1
```
- **Dashboard**: `http://127.0.0.1:5173`
- **FastAPI Swagger Docs**: `http://127.0.0.1:8000/docs`
- **Prometheus Metrics**: `http://127.0.0.1:8000/metrics`

### Linux / macOS
```bash
chmod +x scripts/*.sh
./scripts/setup.sh
./scripts/demo.sh
```

### Full Docker Mode (Linux / Virtualization-Enabled Hosts)
```powershell
.\scripts\start.ps1
# or selective profiles:
docker compose --profile core --profile streaming --profile analytics up -d
```

---

## Key Capabilities & Demonstrations

### 1. Synthetic Banking Data Generator (`generators/`)
- Supports `development` (10K), `small` (100K), `medium` (1M), `large` (10M), and `stress` (50M) presets:
```bash
python -m generators.cli --transactions 10000 --seed 42
python -m generators.cli --transactions 1000000 --seed 42
python -m generators.stream --rate 1000 --duration 300 --mode local
```

### 2. Debezium CDC, Kafka KRaft & Avro Evolution
- `REPLICA IDENTITY FULL` + `banking_cdc_pub` (`WITH (publish_via_partition_root = true)`) capture inserts, updates, deletes, and snapshots via `pgoutput`.
- Delete operations emit `op="d"` + Kafka tombstone frames (`value=None`).
- Avro `v2` adds default-valued `device_fingerprint` and `risk_flag_v2`, verified `BACKWARD`-compatible via automated CI tests.

### 3. Spark Structured Streaming & Delivery Semantics
- **Bronze**: Append-only raw CDC archive.
- **Silver**: Effectively-once via idempotent Delta Lake `MERGE INTO` guarded by `(updated_at, cdc_lsn)` monotonicity so stale out-of-order updates cannot overwrite newer records.
- **Gold**: `15 minutes` watermarked 1-hour tumbling currency summaries and 5-minute/1-minute sliding channel metrics.
- See [docs/spark-streaming.md](docs/spark-streaming.md).

### 4. Data Quality & Advanced SQL Warehousing
- **35 Automated DQ Rules** (`DQ-001`..`DQ-035`) with quarantine isolation, column lineage, PII masking audit, and Great Expectations suite export ([docs/data-quality.md](docs/data-quality.md)).
- **32 Analytical SQL Queries** featuring recursive CTE calendar/hour spines, `ROW_NUMBER`/`RANK`/`DENSE_RANK`/`LAG`/`LEAD`/`NTILE`, cohort retention, and double-entry balance checks ([analytics/queries/01_analytical_queries.sql](analytics/queries/01_analytical_queries.sql)).

---

## Measured Benchmarks & Failure Recovery

Full details in [docs/performance-report.md](docs/performance-report.md) and [docs/failure-recovery.md](docs/failure-recovery.md).

| Scale (Transactions) | Gen Rate (EPS) | OLAP Load (s) | Raw Scan -> Pre-Aggregated | Speedup | Uncached P95 -> Cached P95 | DQ Score |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **10,000** | `5,656.11` | `0.614s` | `7.475 ms` → `2.167 ms` | **3.45x** | `15.492 ms` → `0.053 ms` | `100.0%` |
| **100,000** | `10,359.47` | `2.312s` | `28.613 ms` → `2.271 ms` | **12.60x** | `18.913 ms` → `0.055 ms` | `100.0%` |
| **1,000,000** | `11,668.34` | `13.601s` | `113.450 ms` → `2.629 ms` | **43.15x** | `31.555 ms` → `0.125 ms` | `100.0%` |

- **Stream Emitter Throughput**: `13,752.25 EPS` (local Debezium CDC envelope stream).
- **Single-Node Windows Cold-Start Spark Micro-Batch**: `122.05 EPS` (`40.97s` for 5,000 rows including JVM cold boot and full Gold overwrite; scaling beyond 5,000 EPS requires persistent cluster executors and incremental Gold merges).

---

## Testing
```powershell
.\scripts\test.ps1
```
- **Ruff**: `All checks passed! 73 files already formatted`
- **Pytest**: `14 passed` (unit, recovery, API, 35 DQ rules, 32 SQL queries, SCD1/SCD2, Spark Structured Streaming + Delta Lake E2E) with **90% Python code coverage**
- **Frontend**: `vitest run` (`1 passed`), `tsc -b && vite build` (`0` errors)

---

## Documentation & Interview Prep
- **Technical Docs**: [Architecture](docs/architecture.md) · [Database Design](docs/database-design.md) · [CDC](docs/cdc-implementation.md) · [Kafka](docs/kafka-design.md) · [Spark Streaming](docs/spark-streaming.md) · [Data Modeling](docs/data-modeling.md) · [Data Quality](docs/data-quality.md) · [Performance](docs/performance-report.md) · [Failure Recovery](docs/failure-recovery.md) · [Deployment](docs/deployment.md) · [Troubleshooting](docs/troubleshooting.md) · [Demo Guide](docs/demo-guide.md) · [API Docs](docs/api-documentation.md) · [ADRs](docs/architecture-decisions.md) · [Compatibility](docs/dependency-compatibility.md)
- **Interview Preparation**: [78 Technical Q&A](docs/interview-preparation.md) · [System Design Explanation](docs/system-design-explanation.md) · [Walkthrough Scripts](docs/project-walkthrough.md) · [Technical Decisions](docs/technical-decisions.md) · [Learning Notes](docs/learning-notes.md) · [Resume Bullets](docs/resume-bullets.md)

## Known Limitations & Future Improvements
- **Local Windows Docker Virtualization**: Local Linux containers cannot boot on hosts with CPU virtualization disabled (`hasNoVirtualization: true`); live multi-container Postgres/Kafka/Debezium/ClickHouse orchestration runs in Linux Docker hosts and GitHub Actions CI.
- **Future v2.0**: Real-time Spark/Flink CEP fraud scoring, OpenTelemetry distributed tracing, and Kubernetes Helm charts.
