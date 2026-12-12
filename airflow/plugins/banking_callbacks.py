"""Shared Airflow callbacks, retry policies, and task helper utilities."""

from __future__ import annotations

from datetime import timedelta
from typing import Any

from config.logging import get_logger

logger = get_logger("airflow.callbacks")


def on_task_failure(context: dict[str, Any]) -> None:
    """Structured failure alert callback invoked by Airflow on task failure."""
    ti = context.get("task_instance")
    dag_id = getattr(ti, "dag_id", "unknown")
    task_id = getattr(ti, "task_id", "unknown")
    run_id = context.get("run_id", "unknown")
    exc = context.get("exception")
    logger.error(
        "airflow_task_failed",
        dag_id=dag_id,
        task_id=task_id,
        run_id=run_id,
        error=str(exc),
    )


DEFAULT_BANKING_ARGS: dict[str, Any] = {
    "owner": "data-engineering-banking",
    "depends_on_past": False,
    "retries": 3,
    "retry_delay": timedelta(minutes=2),
    "retry_exponential_backoff": True,
    "max_retry_delay": timedelta(minutes=30),
    "execution_timeout": timedelta(minutes=45),
    "on_failure_callback": on_task_failure,
}
