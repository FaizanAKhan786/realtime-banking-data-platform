"""Unit tests validating all 8 Airflow DAG definitions."""

from __future__ import annotations

import ast
from pathlib import Path

import pytest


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
