$ErrorActionPreference = "Stop"
$Root = Split-Path -Parent $PSScriptRoot
Set-Location $Root

Write-Host "=== Running End-to-End Banking Pipeline Demonstration ===" -ForegroundColor Cyan
.\.venv\Scripts\python.exe -m generators.cli --transactions 10000 --seed 42 --seed-db
.\.venv\Scripts\python.exe -m generators.stream --rate 1000 --duration 2 --mode local
.\.venv\Scripts\python.exe -m spark_jobs.streaming.pipeline --source file
.\.venv\Scripts\python.exe -c "from pathlib import Path; from storage.local_analytics import LocalAnalyticalStore; from analytics.warehouse_scd import StarSchemaWarehouse; from quality.framework import DataQualityEngine; from quality.reconciliation import reconcile_oltp_vs_analytical; LocalAnalyticalStore().load_from_dataset_dir(Path('data/samples')); wh = StarSchemaWarehouse(); wh.apply_scd1_branches_and_merchants(); wh.apply_scd2_customers(); wh.load_fact_transactions_incremental(); dq = DataQualityEngine().run_all_rules(); rec = reconcile_oltp_vs_analytical(); print('DQ Score:', dq['overall_score_pct'], '% | Reconciliation:', rec['status'])"
.\scripts\start-lite.ps1
Write-Host "Demo Ready! Open http://127.0.0.1:5173 in your browser." -ForegroundColor Green
