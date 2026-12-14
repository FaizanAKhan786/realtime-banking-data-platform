# Acceptance Criteria & Definition of Done

Every requirement below is tracked strictly as `PASS`, `FAIL`, `BLOCKED`, or `NOT TESTED`, distinguishing `Locally Verified`, `CI Verified`, `Configured Only`, and `Blocked`.

| # | Requirement | Status | Boundary & Evidence |
| --- | --- | --- | --- |
| 1 | 13-table normalized banking DB schema, Alembic & balanced `NUMERIC(18,4)` ledger | PASS | **Locally Verified + CI Verified**: `database/models.py`, `database/ledger.py`, `test_database_ledger.py` |
| 2 | Deterministic synthetic data (10K–1M) with temporal realism & anomalies | PASS | **Locally Verified**: `generators/engine.py` (`opened_at`/`disbursed_at` fixed for DQ-037/038); 10K/100K/1M executed |
| 3 | Avro v1/v2 + JSON CDC contract decoders, tombstones, `failOnDataLoss=True` & gap metrics | PASS | **Locally Verified + CI-Targeted**: `cdc_processor.py`, `pipeline.py`, `test_kafka_decoder_and_sink_recovery.py`; live Kafka/Debezium E2E wired in `ci-integration.yml` |
| 4 | Crash-between-Bronze-and-Silver sink retry safety & Bronze replay | PASS | **Locally Verified**: `process_cdc_microbatch(..., simulate_crash_after_bronze=True)` & `replay_bronze_to_silver()` tested cleanly |
| 5 | Consistent Redshift `COPY MANIFEST` from `_delta_log`, Iceberg v2 demo & 8 Glue ETL jobs | PASS | **Locally Verified (PySpark) / Configured (AWS Glue)**: `manifest_exporter.py`, `iceberg_demo.py`, `aws/glue/jobs/*`, `test_governance_and_aws_artifacts.py` |
| 6 | Redshift DDL, materialized views, optimization guide & Athena SQL comparisons | PASS (SQL/Config) / BLOCKED (Live Cloud) | **Configured + Offline Parsed**: `warehouse/redshift/*`, `analytics/athena/01_athena_queries.sql`, `docs/redshift-optimization.md` |
| 7 | `dbt` project (`26` models, incremental `fct_transactions`, `snap_customers` SCD2, `37` tests) | PASS (DuckDB) / BLOCKED (Live Redshift) | **Locally Verified**: `dbt snapshot/run/test` passed on DuckDB; `dbt parse --target redshift` passed (`EXIT=0`) |
| 8 | 50+ distinct analytical SQL queries & known-balance fixture validation | PASS | **Locally Verified**: `54` queries in `analytics/queries/` tested in `test_quality_and_analytics.py` & `test_known_balance_regression.py` |
| 9 | 50+ Data Quality checks, quarantine, YAML data contracts & synthetic Lake Formation RBAC | PASS | **Locally Verified**: `52` SQL DQ rules (`100.0%` clean pass), `quality/governance.py`, `transactions_contract_v2.yaml` |
| 10 | 8 Airflow DAG callables executed + MWAA configs + EventBridge/SQS/Lambda/Step Functions | PASS (Local Exec) / CONFIGURED (Cloud) | **Locally Verified**: `test_airflow_dags.py` executes all 8 DAG callables + Lambda idempotency/DLQ tests |
| 11 | Modular Terraform (`12` modules, opt-in `enabled=false` cost guardrails) + CI `terraform validate` | PASS (Config) / BLOCKED (Live Apply) | **Configured + CI Validated**: `infrastructure/terraform/modules/*`, `dev.tfvars.example`, `prod.tfvars.example` |
| 12 | FastAPI drill-down/lineage/recovery endpoints + CloudWatch EMF + Prometheus alerts | PASS | **Locally Verified**: `test_api_and_cache.py`, `monitoring/cloudwatch.py`, `monitoring/prometheus/alert_rules.yml` |
| 13 | React UI drill-down drawer, DQ 52-rule display & Infrastructure lineage/recovery panels | PASS | **Locally Verified**: `vitest run` (`1/1`), `vite build`, live Chromium audit (`0` console/HTTP errors) |
| 14 | 10K/100K/1M benchmarks with `psutil` CPU/RAM/disk, 100-sample P50/P95/P99 & Spark cold/warm | PASS | **Locally Verified**: `benchmarks/results/benchmark_results.csv`, `latest_benchmark.json`, `docs/performance-report.md` |
| 15 | Test coverage >= 85%, clean Ruff lint/format, docs, 90 Interview Q&A & 5 Resume Bullets | PASS | **Locally Verified**: `24 passed, 2 skipped`, **88% coverage**, `ruff check` + `ruff format --check` clean |
| 16 | Live Docker Postgres/Kafka/Debezium/ClickHouse/Redis E2E + GitHub Actions PR/CI check run | BLOCKED (Local Docker) / CI-TARGETED | Windows host `hasNoVirtualization: true`; feature branch pushed & CI run inspected on GitHub |
