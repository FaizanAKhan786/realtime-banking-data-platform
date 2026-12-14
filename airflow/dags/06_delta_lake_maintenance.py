"""Airflow DAG 6: Delta Lake Compaction (OPTIMIZE) and Retention Cleanup (VACUUM)."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from config.settings import get_settings
from spark_jobs.session import build_spark_session
from storage.delta.manager import optimize_delta_table


def _maintain_delta_tables() -> list[dict]:
    cfg = get_settings()
    targets = [
        cfg.delta_base_path / rel
        for rel in ("bronze/transactions_cdc", "silver/transactions")
        if (cfg.delta_base_path / rel / "_delta_log").exists()
    ]
    if not targets:
        return []
    spark = build_spark_session(app_name="DeltaMaintenance", settings=cfg)
    results = []
    try:
        for p in targets:
            results.append(optimize_delta_table(spark, p, retention_hours=168))
    finally:
        spark.stop()
    return results


with DAG(
    dag_id="banking_06_delta_lake_maintenance",
    default_args=DEFAULT_BANKING_ARGS,
    description="Compacts small streaming micro-batch files and vacuums expired Delta snapshots",
    schedule="0 3 * * 0",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["banking", "delta-lake", "maintenance"],
) as dag:
    delta_maint_task = PythonOperator(
        task_id="optimize_and_vacuum_delta_tables",
        python_callable=_maintain_delta_tables,
    )
