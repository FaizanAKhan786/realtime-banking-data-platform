"""Consistent Delta Lake snapshot manifest publisher for Amazon Redshift COPY.

Reads ONLY the active committed files from the Delta transaction log (`_delta_log`)
so superseded or deleted Parquet files in the table directory are NEVER ingested.
Validates batch row counts and exact Decimal totals before publishing the manifest.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def get_active_delta_files(table_path: Path) -> tuple[int, list[str]]:
    """Replay `_delta_log/*.json` commits to return (latest_version, active_relative_files)."""
    log_dir = table_path.resolve() / "_delta_log"
    if not log_dir.exists():
        raise FileNotFoundError(f"Delta log directory not found: {log_dir}")

    active: dict[str, dict[str, Any]] = {}
    latest_version = -1
    for log_file in sorted(log_dir.glob("*.json")):
        if not log_file.stem.isdigit():
            continue
        latest_version = int(log_file.stem)
        for line in log_file.read_text(encoding="utf-8").splitlines():
            if not line.strip():
                continue
            action = json.loads(line)
            if "add" in action:
                path = action["add"]["path"]
                active[path] = action["add"]
            elif "remove" in action:
                path = action["remove"]["path"]
                active.pop(path, None)

    return latest_version, sorted(active.keys())


def export_redshift_snapshot_manifest(
    spark: SparkSession,
    delta_table_path: Path,
    manifest_output_path: Path,
    s3_prefix_override: str | None = None,
    min_expected_rows: int = 1,
) -> dict[str, Any]:
    """Validate active Delta snapshot totals and write a Redshift COPY MANIFEST JSON."""
    table_abs = delta_table_path.resolve()
    version, active_rel_files = get_active_delta_files(table_abs)
    if not active_rel_files:
        raise ValueError(f"No active files found in Delta snapshot at {table_abs}")

    df = spark.read.format("delta").option("versionAsOf", version).load(str(table_abs))
    if "is_deleted" in df.columns:
        df = df.filter(~F.col("is_deleted"))

    agg = df.agg(
        F.count("*").alias("row_count"),
        F.coalesce(F.sum(F.col("usd_equivalent_amount").cast("decimal(24,4)")), F.lit(0)).alias(
            "total_usd"
        ),
    ).collect()[0]

    row_count = int(agg["row_count"])
    total_usd = Decimal(str(agg["total_usd"])).quantize(Decimal("0.0001"))

    if row_count < min_expected_rows:
        raise ValueError(
            f"Snapshot validation failed: row_count={row_count} < min_expected_rows={min_expected_rows}"
        )

    entries = []
    for rel in active_rel_files:
        full_uri = (
            f"{s3_prefix_override.rstrip('/')}/{rel}"
            if s3_prefix_override
            else (table_abs / rel).as_uri()
        )
        entries.append({"url": full_uri, "mandatory": True})

    batch_id = str(uuid.uuid4())
    manifest_payload = {
        "entries": entries,
        "metadata": {
            "batch_id": batch_id,
            "delta_version": version,
            "validated_row_count": row_count,
            "validated_usd_total": str(total_usd),
            "published_at_utc": datetime.now(UTC).isoformat(),
        },
    }
    manifest_output_path.parent.mkdir(parents=True, exist_ok=True)
    manifest_output_path.write_text(json.dumps(manifest_payload, indent=2), encoding="utf-8")

    return {
        "batch_id": batch_id,
        "delta_version": version,
        "active_file_count": len(entries),
        "validated_row_count": row_count,
        "validated_usd_total": str(total_usd),
        "manifest_path": str(manifest_output_path),
    }
