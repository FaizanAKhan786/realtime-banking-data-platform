# Changelog

All notable changes to the **Real-Time Banking Transaction Processing & CDC Platform** are documented in this file.

## [1.1.0] - 2026-12-14 (AWS Data Platform Upgrade)
### Added
- **Streaming & CDC Hardening**: Confluent Avro `v1`/`v2` and explicit JSON contract decoding (`decode_kafka_stream_values`), tombstone handling, `failOnDataLoss=true` gap alerting (`DATA_GAP_DETECTED_TOTAL`), atomic Bronze crash-and-replay verification (`simulate_crash_after_bronze` + `replay_bronze_to_silver`), and live PostgreSQL -> Debezium -> Kafka -> Spark -> Delta E2E harness (`tests/integration/test_live_kafka_cdc_e2e.py`).
- **AWS Lakehouse & Glue**: Consistent Delta `_delta_log` -> Redshift `COPY MANIFEST` exporter (`storage/delta/manifest_exporter.py`), isolated Apache Iceberg v2 snapshot demo (`storage/iceberg_demo.py`), 8 Glue PySpark ETL jobs (`aws/glue/jobs/`) sharing core transformations, and Glue catalog/crawler/workflow config (`aws/glue/catalog_and_workflows.yaml`).
- **Redshift, Athena & dbt Warehouse**: Redshift Serverless schemas, manifest COPY/MERGE, materialized views (`warehouse/redshift/`), 5 Athena queries (`analytics/athena/`), and a 26-model `dbt_project/` (`snap_customers` SCD2, incremental `fct_transactions`, 37 data & double-entry ledger tests).
- **Analytics, DQ, Governance & Orchestration**: Expanded SQL suite from 32 to **54 queries** + known-balance regression tests + Power BI DAX measures; expanded DQ framework from 35 to **52 rules** + synthetic Lake Formation RBAC & YAML contracts (`quality/governance.py`); fixed synthetic `opened_at`/`disbursed_at` timestamps; added end-to-end Airflow DAG execution tests, MWAA configs (`aws/mwaa/`), and idempotent EventBridge/SQS/Lambda/Step Functions (`aws/event_driven/`).
- **Infrastructure, Observability & UI**: Modularized Terraform across **12 modules** (`infrastructure/terraform/modules/*`) with `enabled = false` cost defaults and budget alerts; added CloudWatch EMF instrumentation, Prometheus SLA/data-gap/Glue alerts, FastAPI lineage/failure-recovery/account-reconciliation endpoints, and React UI aggregate-to-transaction drill-down with validation & lineage drawer.
- **Documentation & Benchmarks**: Re-ran 10K/100K/1M benchmarks with `psutil` CPU/memory/disk, 100-iteration P50/P95/P99, and separated Spark cold vs warm runs; added `redshift-optimization.md`, `data-dictionary.md`, `governance.md`, `cost-and-cleanup.md`, updated `INTERVIEW_PREPARATION.md` (90 Q&A + live demo script + real failures encountered) and `RESUME_BULLETS.md` (5 bullets + skills matrix).

## [1.0.0] - 2026-12-13
### Added
- Initial 13-table PostgreSQL ledger, Faker generator, Debezium/Kafka KRaft/Spark Structured Streaming pipeline, Delta/ClickHouse/DuckDB/Redis layers, 32 SQL queries, 35 DQ rules, 8 Airflow DAGs, FastAPI, 6-page React UI, monitoring, benchmarks, docs, and dual CI workflows.
