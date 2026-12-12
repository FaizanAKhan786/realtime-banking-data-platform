"""Airflow DAG 5: Controlled Dead-Letter Queue (DLQ) & Quarantine Reprocessing."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from quality.reconciliation import reprocess_quarantined_records


def _reprocess_dlq() -> dict:
    return reprocess_quarantined_records()


with DAG(
    dag_id="banking_05_dlq_reprocessing",
    default_args=DEFAULT_BANKING_ARGS,
    description="Controlled remediation and validation of quarantined / DLQ banking events",
    schedule="0 */4 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["banking", "dlq", "recovery"],
) as dag:
    reprocess_task = PythonOperator(
        task_id="reprocess_quarantined_events",
        python_callable=_reprocess_dlq,
    )
