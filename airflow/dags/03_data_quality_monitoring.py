"""Airflow DAG 3: Automated 35-Rule Data Quality Monitoring."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from quality.framework import DataQualityEngine


def _run_dq_suite() -> dict:
    engine = DataQualityEngine()
    report = engine.run_all_rules()
    if report["overall_score_pct"] < 95.0:
        raise RuntimeError(
            f"Data quality score below SLA threshold: {report['overall_score_pct']}%"
        )
    return report


with DAG(
    dag_id="banking_03_data_quality_monitoring",
    default_args=DEFAULT_BANKING_ARGS,
    description="Runs all 35 SQL data quality validation rules and exports GE suite",
    schedule="0 */2 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["banking", "data-quality", "governance"],
) as dag:
    dq_task = PythonOperator(
        task_id="execute_35_dq_rules",
        python_callable=_run_dq_suite,
    )
