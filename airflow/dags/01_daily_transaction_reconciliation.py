"""Airflow DAG 1: Daily Transaction & Double-Entry Ledger Reconciliation."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from quality.reconciliation import reconcile_oltp_vs_analytical


def _run_reconciliation(**context) -> dict:
    data_interval_start = context.get("data_interval_start")
    data_interval_end = context.get("data_interval_end")
    result = reconcile_oltp_vs_analytical()
    result["data_interval_start"] = str(data_interval_start)
    result["data_interval_end"] = str(data_interval_end)
    if result["status"] != "RECONCILED":
        raise RuntimeError(f"Reconciliation mismatch detected: {result}")
    return result


with DAG(
    dag_id="banking_01_daily_reconciliation",
    default_args=DEFAULT_BANKING_ARGS,
    description="Idempotent daily reconciliation between OLTP ledger and analytical warehouse",
    schedule="0 1 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    max_active_runs=1,
    tags=["banking", "reconciliation", "finance"],
) as dag:
    reconcile_task = PythonOperator(
        task_id="reconcile_oltp_and_warehouse",
        python_callable=_run_reconciliation,
    )
