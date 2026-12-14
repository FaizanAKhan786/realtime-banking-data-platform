"""Unit & execution tests validating all 8 Airflow DAGs + AWS EventBridge/Lambda handler."""

from __future__ import annotations

import ast
import importlib.util
import json
import sys
import types
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import pytest

from aws.event_driven.lambda_handler import IdempotencyRegistry, process_sqs_s3_event_batch
from config.settings import get_settings
from generators.engine import BankingDataGenerator
from generators.profiles import resolve_profile
from storage.local_analytics import LocalAnalyticalStore


class _FakeOperator:
    def __init__(self, task_id: str, python_callable: Any = None, **_kwargs: Any) -> None:
        self.task_id = task_id
        self.python_callable = python_callable

    def __rshift__(self, other: Any) -> Any:
        return other

    def __rrshift__(self, other: Any) -> Any:
        return self


class _FakeDAG:
    def __init__(self, dag_id: str, **_kwargs: Any) -> None:
        self.dag_id = dag_id

    def __enter__(self) -> _FakeDAG:
        return self

    def __exit__(self, *_args: Any) -> None:
        return None


@contextmanager
def _mock_airflow_modules():
    """Provide lightweight Airflow stubs so DAG Python callables execute without Airflow server."""
    saved: dict[str, Any] = {}
    targets = (
        "airflow",
        "airflow.operators",
        "airflow.operators.python",
        "airflow.models",
        "airflow.models.param",
    )
    for mod in targets:
        saved[mod] = sys.modules.get(mod)

    airflow_mod = types.ModuleType("airflow")
    airflow_mod.__path__ = [str(Path("airflow").resolve())]  # type: ignore[attr-defined]
    airflow_mod.DAG = _FakeDAG  # type: ignore[attr-defined]
    operators_mod = types.ModuleType("airflow.operators")
    python_mod = types.ModuleType("airflow.operators.python")
    python_mod.PythonOperator = _FakeOperator  # type: ignore[attr-defined]
    models_mod = types.ModuleType("airflow.models")
    param_mod = types.ModuleType("airflow.models.param")
    param_mod.Param = lambda default, **_kw: default  # type: ignore[attr-defined]

    sys.modules["airflow"] = airflow_mod
    sys.modules["airflow.operators"] = operators_mod
    sys.modules["airflow.operators.python"] = python_mod
    sys.modules["airflow.models"] = models_mod
    sys.modules["airflow.models.param"] = param_mod
    try:
        yield
    finally:
        for mod, orig in saved.items():
            if orig is None:
                sys.modules.pop(mod, None)
            else:
                sys.modules[mod] = orig


def _load_dag_module(dag_file: Path) -> Any:
    spec = importlib.util.spec_from_file_location(f"dag_{dag_file.stem}", dag_file)
    assert spec is not None and spec.loader is not None
    mod = importlib.util.module_from_spec(spec)
    spec.loader.exec_module(mod)
    return mod


@pytest.mark.unit
def test_all_eight_airflow_dags_syntax_and_contracts() -> None:
    dags_dir = Path("airflow/dags")
    dag_files = sorted(dags_dir.glob("*.py"))
    assert len(dag_files) == 8

    for dag_file in dag_files:
        src = dag_file.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=str(dag_file))
        assert tree is not None
        assert "DEFAULT_BANKING_ARGS" in src
        assert "DAG(" in src
        assert "dag_id=" in src


@pytest.mark.unit
def test_execute_airflow_dag_callables_end_to_end(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    """Actually execute Airflow DAG task callables against an isolated deterministic dataset."""
    data_dir = tmp_path / "samples"
    duck_path = tmp_path / "analytics.duckdb"
    q_dir = tmp_path / "quarantine"
    delta_dir = tmp_path / "delta"
    q_dir.mkdir(parents=True, exist_ok=True)
    delta_dir.mkdir(parents=True, exist_ok=True)

    BankingDataGenerator(profile=resolve_profile(transactions=200), seed=42).generate_to_files(
        data_dir, inject_anomalies=False
    )
    LocalAnalyticalStore(db_path=duck_path).load_from_dataset_dir(data_dir)

    monkeypatch.setenv("LOCAL_DUCKDB_PATH", str(duck_path))
    monkeypatch.setenv("QUARANTINE_BASE_PATH", str(q_dir))
    monkeypatch.setenv("DELTA_BASE_PATH", str(delta_dir))
    get_settings.cache_clear()

    try:
        with _mock_airflow_modules():
            dags_dir = Path("airflow/dags")
            # DAG 2: Historical Backfill
            dag2 = _load_dag_module(dags_dir / "02_historical_data_backfill.py")
            dag_run_obj = types.SimpleNamespace(conf={"source_dir": str(data_dir)})
            backfill_res = dag2._run_backfill(dag_run=dag_run_obj)
            assert backfill_res["fact_transactions"] == 200

            # DAG 7: Dimension SCD updates
            dag7 = _load_dag_module(dags_dir / "07_dimension_scd_updates.py")
            assert dag7._sync_scd1()["dim_branch"] > 0
            assert dag7._sync_scd2()["inserted_versions"] > 0
            assert dag7._sync_facts() == 200

            # DAG 1: Daily Reconciliation
            dag1 = _load_dag_module(dags_dir / "01_daily_transaction_reconciliation.py")
            recon_res = dag1._run_reconciliation(
                data_interval_start="2026-12-01", data_interval_end="2026-12-02"
            )
            assert recon_res["status"] == "RECONCILED"

            # DAG 3: 52-Rule Data Quality Monitoring
            dag3 = _load_dag_module(dags_dir / "03_data_quality_monitoring.py")
            dq_res = dag3._run_dq_suite()
            assert dq_res["rules_evaluated"] == 52
            assert dq_res["overall_score_pct"] >= 99.0

            # DAG 4: Daily Banking Summaries
            dag4 = _load_dag_module(dags_dir / "04_daily_banking_summaries.py")
            summary_res = dag4._refresh_summaries()
            assert summary_res["queries_executed"] >= 50

            # DAG 5: DLQ Reprocessing
            (q_dir / "quarantined_transactions.jsonl").write_text(
                json.dumps(
                    {
                        "quarantine_id": "q-1",
                        "payload": {
                            "transaction_id": "tx-fix",
                            "currency": "QAR",
                            "transaction_type": "card_payment",
                            "channel": "mobile_app",
                            "status": "settled",
                            "amount": "55.00",
                        },
                    }
                )
                + "\n",
                encoding="utf-8",
            )
            dag5 = _load_dag_module(dags_dir / "05_dlq_record_reprocessing.py")
            dlq_res = dag5._reprocess_dlq()
            assert dlq_res["recovered"] == 1

            # DAG 6: Delta Maintenance (no delta tables yet -> safe empty list)
            dag6 = _load_dag_module(dags_dir / "06_delta_lake_maintenance.py")
            assert dag6._maintain_delta_tables() == []

            # DAG 8: Pipeline Health Report
            dag8 = _load_dag_module(dags_dir / "08_pipeline_health_report.py")
            health_res = dag8._generate_health_report()
            assert health_res["reconciliation_status"] == "RECONCILED"
            assert (q_dir / "pipeline_health_report.json").exists()
    finally:
        get_settings.cache_clear()


@pytest.mark.unit
def test_aws_event_driven_lambda_idempotency_ownership_and_dlq(tmp_path: Path) -> None:
    registry = IdempotencyRegistry(db_path=tmp_path / "idem.sqlite")
    launched: list[dict[str, Any]] = []
    alerts: list[dict[str, Any]] = []

    event = {
        "Records": [
            {
                "messageId": "m-1",
                "body": json.dumps(
                    {
                        "detail": {
                            "bucket": {"name": "lake"},
                            "object": {"key": "raw/events/b1.parquet", "etag": "e1"},
                        }
                    }
                ),
            },
            {
                # Duplicate SQS delivery -> skipped safely!
                "messageId": "m-2",
                "body": json.dumps(
                    {
                        "detail": {
                            "bucket": {"name": "lake"},
                            "object": {"key": "raw/events/b1.parquet", "etag": "e1"},
                        }
                    }
                ),
            },
            {
                # Gold prefix owned by Airflow -> ignored!
                "messageId": "m-3",
                "body": json.dumps(
                    {
                        "detail": {
                            "bucket": {"name": "lake"},
                            "object": {"key": "gold/daily_summary/p.parquet", "etag": "e2"},
                        }
                    }
                ),
            },
            {
                # Downstream failure -> reported in batchItemFailures for SQS DLQ
                "messageId": "m-4",
                "body": json.dumps(
                    {
                        "detail": {
                            "bucket": {"name": "lake"},
                            "object": {"key": "bronze/force_fail.parquet", "etag": "e3"},
                        }
                    }
                ),
            },
        ]
    }

    res = process_sqs_s3_event_batch(
        event,
        registry=registry,
        step_function_launcher=launched.append,
        sns_notifier=alerts.append,
    )
    assert res["processed"] == 1
    assert res["skipped_duplicates"] == 1
    assert res["ignored_non_owned"] == 1
    assert res["batchItemFailures"] == [{"itemIdentifier": "m-4"}]
    assert len(launched) == 1
    assert len(alerts) == 1
