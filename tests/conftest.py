"""Pytest session fixtures and clean PySpark JVM teardown helpers for Windows stability."""

from __future__ import annotations

import pytest


@pytest.fixture(autouse=True)
def _cleanup_orphan_spark_gateway() -> None:
    """Ensure PySpark clears half-closed Py4J gateways between independent Spark tests."""
    yield
    try:
        from pyspark import SparkContext

        if SparkContext._active_spark_context is None and SparkContext._gateway is not None:
            SparkContext._gateway.shutdown()
            SparkContext._gateway = None
            SparkContext._jvm = None
    except Exception:
        pass
