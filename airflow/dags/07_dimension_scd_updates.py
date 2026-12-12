"""Airflow DAG 7: SCD Type 1 & SCD Type 2 Dimension Synchronization."""

from __future__ import annotations

from datetime import UTC, datetime

from airflow import DAG
from airflow.operators.python import PythonOperator
from airflow.plugins.banking_callbacks import DEFAULT_BANKING_ARGS
from analytics.warehouse_scd import StarSchemaWarehouse


def _sync_scd1() -> dict:
    return StarSchemaWarehouse().apply_scd1_branches_and_merchants()


def _sync_scd2() -> dict:
    return StarSchemaWarehouse().apply_scd2_customers()


def _sync_facts() -> int:
    return StarSchemaWarehouse().load_fact_transactions_incremental()


with DAG(
    dag_id="banking_07_dimension_scd_updates",
    default_args=DEFAULT_BANKING_ARGS,
    description="Updates SCD1 branch/merchant/account dims, SCD2 customer history, and fact_transactions",
    schedule="15 * * * *",
    start_date=datetime(2026, 12, 1, tzinfo=UTC),
    catchup=False,
    tags=["banking", "warehouse", "scd2"],
) as dag:
    t1 = PythonOperator(task_id="sync_scd1_dimensions", python_callable=_sync_scd1)
    t2 = PythonOperator(task_id="sync_scd2_customers", python_callable=_sync_scd2)
    t3 = PythonOperator(task_id="load_incremental_facts", python_callable=_sync_facts)
    [t1, t2] >> t3
