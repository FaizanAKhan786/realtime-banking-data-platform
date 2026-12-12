"""Airflow DAG 4: Daily Banking Financial Summaries & Analytical Views."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from analytics.query_runner import run_all_queries


def _refresh_summaries() -> dict:
    results = run_all_queries()
    return {"queries_executed": len(results)}


with DAG(
    dag_id="banking_04_daily_banking_summaries",
    default_args=DEFAULT_BANKING_ARGS,
    description="Refreshes analytical summary views and validates 32 analytical SQL queries",
    schedule="30 1 * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["banking", "analytics", "summaries"],
) as dag:
    summary_task = PythonOperator(
        task_id="refresh_daily_banking_summaries",
        python_callable=_refresh_summaries,
    )
