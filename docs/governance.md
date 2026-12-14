# Data Governance, Security, Contracts & Lineage

## 1. Access Control & Encryption
- **IAM Least Privilege (`infrastructure/terraform/modules/kms_iam_secrets`)**: Execution roles for Glue, EMR Serverless, Redshift Serverless, Lambda, and MWAA are scoped strictly to the lakehouse S3 bucket ARN (`s3://<prefix>-<env>-delta-lakehouse/*`) and CloudWatch logging — no wildcard `*` S3 permissions.
- **KMS & Secrets Manager**: Customer-managed CMK support (`enable_key_rotation = true`), S3 public access blocked at account/bucket level, SSE-AES256/KMS encryption enforced, and Secrets Manager referenced for RDS credentials.
- **Lake Formation RBAC Simulation (`quality/governance.py`)**: Evaluates role-based row-level and column-level filters locally on synthetic records (`role_qatar_analyst` sees `country='Qatar'` with masked `email`/`phone`/`national_id_masked`/`source_account_id`; `role_bi_viewer` denies `national_id_masked`; `role_risk_compliance` holds unmasked auditor view). Verified via `tests/unit/test_governance_and_aws_artifacts.py`.

## 2. Declarative Data Contracts & Automated 52-Rule Quality Gate
- **Contract (`quality/contracts/transactions_contract_v2.yaml`)**: Defines dataset ownership (`data-platform-governance@synthetic-bank.local`), 5-minute freshness SLA, KMS encryption key alias, non-null guarantees, ISO currency allow-list, and strict `decimal(18,4) > 0` checks. Validated programmatically by `validate_data_contract()`.
- **52 Automated DQ Rules (`quality/framework.py`)**: Expanded from 35 core checks to 52 rules covering nullability, uniqueness, referential integrity, double-entry `DEBIT == CREDIT` balance, temporal consistency (`created_at <= updated_at`, `paid_at >= disbursed_at`, `event_time >= opened_at - 1d`), freshness SLA, PII masking verification, and invalid state transitions.

## 3. End-to-End Data Lineage
Exposed live via `GET /api/v1/lineage` and per-transaction via `GET /api/v1/transactions/{id}`:
1. **OLTP**: PostgreSQL 16 `transactions` + `transaction_entries` (`postgres.public.*`)
2. **CDC**: Debezium 2.7 `pgoutput` logical decoding -> Kafka KRaft (`banking.public.transactions`) + Confluent Schema Registry Avro v1/v2
3. **Streaming & Lakehouse**: Spark Structured Streaming `availableNow`/continuous -> Delta Bronze -> Delta Silver (`MERGE INTO` with LSN ordering) -> Redshift snapshot manifest (`_delta_log` replay)
4. **Warehouse & Serving**: `dbt` Staging -> Intermediate Ledger/As-Of -> Star Schema Marts (`DuckDB` local / `Redshift Serverless` cloud) -> `FastAPI` + `React` drill-down drawer
