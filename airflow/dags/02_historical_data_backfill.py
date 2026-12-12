"""Airflow DAG 2: Parameterized & Idempotent Historical Data Backfill."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

from airflow import DAG
from airflow.models.param import Param
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from analytics.warehouse_scd import StarSchemaWarehouse
from storage.local_analytics import LocalAnalyticalStore


def _run_backfill(**context) -> dict:
    conf = context.get("dag_run").conf if context.get("dag_run") else {}
    source_dir = Path(conf.get("source_dir", "data/samples"))
    store = LocalAnalyticalStore()
    counts = store.load_from_dataset_dir(source_dir)
    wh = StarSchemaWarehouse()
    fact_count = wh.load_fact_transactions_incremental()
    return {"loaded_counts": counts, "fact_transactions": fact_count}


with DAG(
    dag_id="banking_02_historical_backfill",
    default_args=DEFAULT_BANKING_ARGS,
    description="Safe parameterized backfill from Parquet/Delta archive into Star Schema",
    schedule=None,
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    params={"source_dir": Param("data/samples", type="string")},
    tags=["banking", "backfill"],
) as dag:
    backfill_task = PythonOperator(
        task_id="execute_idempotent_backfill",
        python_callable=_run_backfill,
    )
