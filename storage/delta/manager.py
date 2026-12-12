"""Delta Lake table management: time travel, history, vacuum, and optimization."""

from __future__ import annotations

from pathlib import Path
from typing import Any

from delta.tables import DeltaTable
from pyspark.sql import DataFrame, SparkSession


def get_table_history(
    spark: SparkSession, table_path: Path, limit: int = 20
) -> list[dict[str, Any]]:
    """Return Delta Lake commit history for auditability and time travel."""
    dt = DeltaTable.forPath(spark, str(table_path.resolve()))
    rows = dt.history(limit).collect()
    return [row.asDict() for row in rows]


def read_time_travel(spark: SparkSession, table_path: Path, version: int) -> DataFrame:
    """Read a historical snapshot of a Delta Lake table by version number."""
    return spark.read.format("delta").option("versionAsOf", version).load(str(table_path.resolve()))


def optimize_delta_table(
    spark: SparkSession, table_path: Path, retention_hours: int = 168
) -> dict[str, Any]:
    """Run Delta compaction and VACUUM safely respecting retention threshold."""
    path_str = str(table_path.resolve())
    dt = DeltaTable.forPath(spark, path_str)
    compact_metrics = dt.optimize().executeCompaction().collect()
    spark.conf.set("spark.databricks.delta.retentionDurationCheck.enabled", "true")
    dt.vacuum(retention_hours)
    return {
        "table_path": path_str,
        "compaction_rows": len(compact_metrics),
        "vacuum_retention_hours": retention_hours,
    }
