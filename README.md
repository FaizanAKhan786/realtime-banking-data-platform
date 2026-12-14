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
  <img src="https://img.shields.io/badge/dbt--core-1.8.9-FF694B?logo=dbt&logoColor=white" alt="dbt"/>
  <img src="https://img.shields.io/badge/AWS-Glue%20%7C%20Redshift%20%7C%20MSK-FF9900?logo=amazonaws&logoColor=white" alt="AWS"/>
  <img src="https://img.shields.io/badge/FastAPI-0.115-009688?logo=fastapi&logoColor=white" alt="FastAPI"/>
  <img src="https://img.shields.io/badge/React-18%20TypeScript-61DAFB?logo=react&logoColor=black" alt="React"/>
</p>

> **Synthetic Data Notice**: All customer, account, merchant, card, loan, and transaction records in this independent portfolio project are deterministically generated synthetic data (`seed=42`). No real banking networks, customer PII, or external financial services are connected.

---

## Project Overview & Business Problem

Modern retail and corporate banks across GCC and global corridors require sub-second visibility into multi-currency payment flows (`QAR`, `AED`, `SAR`, `INR`, `USD`, `EUR`, `GBP`) without adding polling load to transactional OLTP ledgers.

This platform solves that end-to-end across both local/Docker execution and modular AWS Lakehouse Infrastructure-as-Code by pairing a **13-table double-entry PostgreSQL 16 ledger** (`NUMERIC(18,4)` precision, idempotency keys, monthly range partitioning) with **Debezium `pgoutput` Change Data Capture**, **Apache Kafka (KRaft) + Avro Schema Registry**, **Spark Structured Streaming** into **Medallion Delta Lake (`Bronze -> Silver -> Gold`)**, **AWS Glue (8 jobs)**, **Amazon Redshift Serverless (`_delta_log` COPY Manifest)** + **`dbt-core` (`26` models, SCD1/SCD2)**, **Athena queries**, **ClickHouse / DuckDB Star Schema**, **Redis cache-aside**, **52 automated Data Quality rules + Lake Formation RBAC**, **8 Airflow/MWAA DAGs**, **EventBridge/SQS/Lambda/Step Functions**, **FastAPI**, a **6-page React TypeScript drill-down dashboard**, and **Prometheus + CloudWatch EMF + Grafana** observability.

## Actual Implementation & Verification Status

| Execution Mode | Status | Notes |
| --- | --- | --- |
| **Lightweight Local Mode (Windows 11)** | **VERIFIED** | Native Python 3.12, Java 17, Hadoop 3.3.6, PySpark 3.5.3 + Delta Lake 3.2.1, `dbt-core` 1.8.9 + `dbt-duckdb` 1.8.4 (26 models, 37 data tests, incremental + SCD2), FastAPI, React + Vite UI (all 6 pages + drill-down drawer visually verified), `24 passed, 2 skipped` pytest at **88% coverage**, 10K/100K/1M benchmarks executed. |
| **Full Docker Mode** | **CONFIGURED & CI-TARGETED** | `docker compose --profile full config --quiet` validated (`EXIT=0`). Local Docker Desktop engine on this host is blocked by `hasNoVirtualization: true`; live multi-container Postgres/Kafka/Debezium/ClickHouse/Redis suites execute in Ubuntu GitHub Actions CI. |
| **AWS Target Platform (`aws/`, `dbt/`, `infrastructure/terraform/`)** | **CONFIGURED + LOCALLY VALIDATED (CLOUD BLOCKED)** | 12 Terraform modules (all paid resources default `enabled = false`), 8 Glue PySpark jobs, Redshift DDL + `_delta_log` COPY Manifest exporter, Athena SQL, MWAA configs, and EventBridge/SQS/Lambda/Step Functions tested locally/offline + `dbt parse --target redshift`. Live AWS provisioning/Redshift runs require authorized cloud credentials. |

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
├── .github/workflows/       # Split lightweight (Ruff, dbt, Terraform, Vite) & live Docker CI workflows
├── airflow/dags/            # 8 Apache Airflow / MWAA DAGs (all task callables executed in pytest)
├── analytics/               # Star Schema SCD1/SCD2, 54 DuckDB SQL queries, 5 Athena SQLs, Power BI DAX
├── api/                     # FastAPI REST + WebSocket/SSE, transaction lineage & validation drill-down
├── aws/                     # 8 AWS Glue ETL jobs, MWAA configs, EventBridge/SQS/Lambda + Step Functions
├── benchmarks/              # Multi-scale 10K/100K/1M scripts, CPU/RAM/P99 CSV/JSON & Spark cold/warm
├── config/                  # Pydantic v2 settings (failOnDataLoss, Avro/JSON modes) & structlog PII masking
├── connectors/              # Debezium Postgres CDC config, Kafka KRaft topic admin & simulator
├── database/                # 13-table SQLAlchemy models, Alembic migrations, Postgres DDL & ledger
├── dbt_project/             # 26 dbt models (staging, int, marts, SCD2 snap_customers, 37 data tests)
├── docker/                  # Dockerfiles (API, Spark, Frontend Nginx)
├── docs/                    # Architecture, Redshift opt, Governance, Data Dict, Cost/Cleanup, 90 Q&A
├── frontend/                # React 18 + TypeScript + Tailwind + Recharts 6-page drill-down UI
├── generators/              # Deterministic Faker CLI & real-time CDC stream generator
├── infrastructure/terraform/# 12 modular AWS Terraform modules (paid workloads default enabled=false)
├── monitoring/              # Prometheus scrape/alerts, CloudWatch EMF logger & 4 Grafana JSONs
├── quality/                 # 52-rule DQ framework, quarantine, YAML contracts & Lake Formation RBAC
├── schemas/                 # Avro v1/v2 schemas & BACKWARD compatibility checker
├── scripts/                 # One-command PowerShell (.ps1) & Linux (.sh) entrypoints
├── spark_jobs/              # Spark Structured Streaming Bronze -> Silver MERGE -> Gold & Kafka decoding
├── storage/                 # Delta Lake + Redshift manifest exporter, Iceberg demo, ClickHouse, DuckDB, Redis
├── warehouse/redshift/      # Redshift Serverless schemas, manifest COPY+MERGE SQL & materialized views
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

### 4. Data Quality, Governance & Advanced SQL Warehousing
- **52 Automated DQ Rules** (`DQ-001`..`DQ-052`) with quarantine isolation, YAML data contracts (`quality/contracts/transactions_contract_v2.yaml`), synthetic AWS Lake Formation RBAC row/column filtering, PII masking audit, and Great Expectations suite export ([docs/data-quality.md](docs/data-quality.md) · [docs/governance.md](docs/governance.md)).
- **54 Analytical SQL Queries + 26 dbt Models**: Recursive CTE calendar/hour spines, `ROW_NUMBER`/`RANK`/`DENSE_RANK`/`LAG`/`LEAD`/`NTILE`, cohort retention, double-entry balance checks ([analytics/queries/01_analytical_queries.sql](analytics/queries/01_analytical_queries.sql) · [analytics/queries/02_warehouse_and_aws_queries.sql](analytics/queries/02_warehouse_and_aws_queries.sql) · [dbt_project/](dbt_project/dbt_project.yml) · [analytics/athena/01_athena_queries.sql](analytics/athena/01_athena_queries.sql)).

---

## Measured Benchmarks & Failure Recovery

Full details in [docs/performance-report.md](docs/performance-report.md) and [docs/failure-recovery.md](docs/failure-recovery.md).

| Scale (Transactions) | Gen Rate (EPS) | OLAP Load (s) | Raw Scan -> Pre-Aggregated | Speedup | Uncached P95 -> Cached P95 | DQ Score (52 Rules) |
| ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| **10,000** | `3,894.08` | `0.826s` | `18.605 ms` → `4.058 ms` | **4.58x** | `18.911 ms` → `0.091 ms` | `100.0%` |
| **100,000** | `8,220.98` | `2.806s` | `30.973 ms` → `2.679 ms` | **11.56x** | `35.518 ms` → `0.094 ms` | `100.0%` |
| **1,000,000** | `10,725.01` | `506.932s` | `351.899 ms` → `8.572 ms` | **41.05x** | `224.272 ms` → `0.331 ms` | `100.0%` |

- **Stream Emitter Throughput**: `5,724.94 EPS` (local Debezium CDC envelope stream).
- **Single-Node Windows Spark Micro-Batch (5,000 rows)**: `62.81 EPS` cold start (`79.61s` including JVM boot) / `161.4 EPS` warm micro-batch (`30.98s` reusing active `SparkSession`); scaling past `5,000 EPS` requires persistent cluster executors and partitioned incremental Gold merges.
- **Modeled AWS Unit Cost Assumption (Not Measured Live)**: `~$0.42 / 1M events` (`me-central-1` EMR Serverless + S3 + MSK Serverless assumption, see [docs/cost-and-cleanup.md](docs/cost-and-cleanup.md)).

---

## Testing
```powershell
.\scripts\test.ps1
```
- **Ruff**: `All checks passed! 98 files already formatted`
- **Pytest**: `24 passed, 2 skipped` (`test_live_postgres_debezium_kafka_spark_delta_e2e` & `test_live_postgres_redis_and_clickhouse_containers` gated for Docker/CI) with **88% Python code coverage** (`2701` statements)
- **dbt**: `dbt snapshot` (`1/1 PASS`), `dbt run` (`26/26 PASS` + incremental second run), `dbt test` (`37/37 PASS`), `dbt parse --target redshift` (`EXIT=0`)
- **Frontend**: `vitest run` (`1 passed`), `tsc -b && vite build` (`0` errors)

---

## Documentation & Interview Prep
- **Technical Docs**: [Architecture](docs/architecture.md) · [Database Design](docs/database-design.md) · [CDC](docs/cdc-implementation.md) · [Kafka](docs/kafka-design.md) · [Spark Streaming](docs/spark-streaming.md) · [Data Modeling](docs/data-modeling.md) · [Redshift Optimization](docs/redshift-optimization.md) · [Governance](docs/governance.md) · [Data Dictionary](docs/data-dictionary.md) · [Cost & Cleanup](docs/cost-and-cleanup.md) · [Data Quality](docs/data-quality.md) · [Performance](docs/performance-report.md) · [Failure Recovery](docs/failure-recovery.md) · [Deployment](docs/deployment.md) · [Troubleshooting](docs/troubleshooting.md) · [Demo Guide](docs/demo-guide.md) · [API Docs](docs/api-documentation.md) · [ADRs](docs/architecture-decisions.md) · [Compatibility](docs/dependency-compatibility.md)
- **Interview Preparation**: [90 Technical Q&A + Live Demo Script](docs/INTERVIEW_PREPARATION.md) · [System Design Explanation](docs/system-design-explanation.md) · [Walkthrough Scripts](docs/project-walkthrough.md) · [Technical Decisions](docs/technical-decisions.md) · [Learning Notes](docs/learning-notes.md) · [Resume Bullets & Skills Matrix](docs/RESUME_BULLETS.md)

## Known Limitations & Future Improvements
- **Local Windows Docker Virtualization**: Local Linux containers cannot boot on hosts with CPU virtualization disabled (`hasNoVirtualization: true`); live multi-container Postgres/Kafka/Debezium/ClickHouse orchestration runs in Linux Docker hosts and GitHub Actions CI.
- **Future v2.0**: Real-time Spark/Flink CEP fraud scoring, OpenTelemetry distributed tracing, and Kubernetes Helm charts.
