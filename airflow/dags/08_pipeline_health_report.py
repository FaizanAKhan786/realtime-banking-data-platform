"""Airflow DAG 8: Platform Pipeline Health & SLA Report."""

from __future__ import annotations

import json
from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from config.settings import get_settings
from quality.framework import DataQualityEngine
from quality.reconciliation import reconcile_oltp_vs_analytical


def _generate_health_report() -> dict:
    cfg = get_settings()
    dq = DataQualityEngine().run_all_rules()
    recon = reconcile_oltp_vs_analytical()
    report = {
        "generated_at": datetime.now(UTC).isoformat(),
        "dq_score_pct": dq["overall_score_pct"],
        "reconciliation_status": recon["status"],
        "warehouse_tx_count": recon["warehouse_transaction_count"],
    }
    out = cfg.quarantine_base_path / "pipeline_health_report.json"
    out.parent.mkdir(parents=True, exist_ok=True)
    out.write_text(json.dumps(report, indent=2), encoding="utf-8")
    return report


with DAG(
    dag_id="banking_08_pipeline_health_report",
    default_args=DEFAULT_BANKING_ARGS,
    description="Generates consolidated operational health, DQ SLA, and reconciliation report",
    schedule="0 */6 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["banking", "monitoring", "sla"],
) as dag:
    health_task = PythonOperator(
        task_id="generate_pipeline_health_report",
        python_callable=_generate_health_report,
    )
