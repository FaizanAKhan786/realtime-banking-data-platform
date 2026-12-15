# AWS Cost Model, Budget Guardrails & Resource Cleanup

> **Note**: Cost figures below are baseline modeled estimates (`me-central-1` pricing). All billable Terraform resources default to `enabled = false`.

## 1. Modeled Cost Assumptions (`me-central-1` / UAE Baseline)
| Service | Configuration Assumption | Modeled Usage Profile | Estimated Monthly / Unit Cost (USD) |
|---|---|---|---|
| **Amazon S3 Lakehouse** | 100 GB Standard + Intelligent-Tiering (`raw/` -> IA @ 30d -> Glacier @ 90d) | 10M events/mo Parquet/Zstd (~15 GB compressed) | ~$0.40 – $2.50 / month |
| **Amazon MSK / Serverless** | Provisioned `2x kafka.t3.small` OR MSK Serverless pay-per-GB ingest | 10M events (~10 GB) | ~$0.42 per 1M events (ingest + EMR compute estimate) / ~$70/mo 24x7 cluster |
| **EMR Serverless (Spark 3.5)** | Auto-stop after 15 min idle, micro-batch burst | 2 vCPUh/day batch/streaming | ~$0.15 – $0.25 per 1M events |
| **AWS Glue (4.0) & Data Catalog** | `G.1X` 2 workers with Job Bookmarks | Hourly cleansing + nightly Redshift load | ~$0.88 per DPU-hour (only billed during active job duration) |
| **Amazon Redshift Serverless** | `8 RPU` base capacity, auto-pause when idle | 1 hr/day active BI reporting | ~$3.00 / RPU-hour (~$90/mo for 1 hr/day vs ~$0 idle) |
| **Amazon MWAA (`mw1.small`)** | Disabled by default in dev (`enable_mwaa = false`) | 24x7 managed Airflow | ~$350/mo (recommended only for `prod`; use local Airflow / GitHub Actions in dev) |

**Cost Optimization Levers**:
1. Keep `enable_mwaa = false`, `enable_msk = false`, `enable_rds_instance = false`, `enable_redshift = false` in dev (`infrastructure/terraform/environments/dev.tfvars.example`).
2. Rely on **event-driven Lambda + SQS + EMR Serverless auto-stop** for bursty S3 arrivals instead of 24x7 provisioned clusters.
3. Enforce S3 Lifecycle Policies (`raw/` archival) and Redshift materialized views (`mv_daily_currency_summary`) to shrink RPU scan seconds.
4. Set `enable_budget_alert = true` (`aws_budgets_budget`, default `$50/mo` dev cap).

## 2. Cleanup & Zero-Surprise Teardown Instructions
### Terraform Cleanup
```powershell
cd infrastructure/terraform
terraform destroy -var-file="environments/dev.tfvars.example"
```
Verify empty S3 buckets before `destroy` (or run `aws s3 rm s3://<bucket> --recursive` only on this project's synthetic bucket).

### Local Docker & Disk Cleanup
```powershell
docker compose --profile full down -v
# Reset local synthetic data interactively (requires confirmation):
.\scripts\reset.ps1
.\scripts\stop.ps1
```
