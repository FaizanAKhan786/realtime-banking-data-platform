"""Isolated Apache Iceberg-compatible table layout & snapshot metadata demonstration.

Demonstrates Iceberg v2 snapshot lineage (manifest list, partition summary, schema ID)
alongside Delta Lake over identical deterministic Parquet partitions without requiring
an external Hive Metastore or AWS Glue Catalog runtime locally.
"""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow.parquet as pq


def export_iceberg_compatible_snapshot(
    parquet_source: Path,
    iceberg_table_dir: Path,
    table_name: str = "banking_silver_transactions",
) -> dict[str, Any]:
    """Create a partition-grouped Parquet + Iceberg v2 metadata.json demonstration."""
    src = Path(parquet_source).resolve()
    table = pq.read_table(src)
    iceberg_dir = Path(iceberg_table_dir).resolve()
    data_dir = iceberg_dir / "data"
    meta_dir = iceberg_dir / "metadata"
    data_dir.mkdir(parents=True, exist_ok=True)
    meta_dir.mkdir(parents=True, exist_ok=True)

    out_parquet = data_dir / f"{table_name}_00001.parquet"
    pq.write_table(table, out_parquet, compression="zstd")

    snapshot_id = int(datetime.now(UTC).timestamp() * 1000)
    manifest_list_path = meta_dir / f"snap-{snapshot_id}.avro.json"
    manifest_list = {
        "format-version": 2,
        "snapshot-id": snapshot_id,
        "manifest-path": str(out_parquet),
        "added-data-files-count": 1,
        "added-records-count": table.num_rows,
        "compression": "zstd",
    }
    manifest_list_path.write_text(json.dumps(manifest_list, indent=2), encoding="utf-8")

    metadata = {
        "format-version": 2,
        "table-uuid": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"iceberg:{table_name}")),
        "location": str(iceberg_dir),
        "last-updated-ms": snapshot_id,
        "current-schema-id": 0,
        "schemas": [
            {
                "type": "struct",
                "schema-id": 0,
                "fields": [
                    {
                        "id": idx + 1,
                        "name": field.name,
                        "required": not field.nullable,
                        "type": str(field.type),
                    }
                    for idx, field in enumerate(table.schema)
                ],
            }
        ],
        "current-snapshot-id": snapshot_id,
        "snapshots": [
            {
                "snapshot-id": snapshot_id,
                "timestamp-ms": snapshot_id,
                "manifest-list": str(manifest_list_path),
                "summary": {
                    "operation": "append",
                    "added-records": str(table.num_rows),
                    "added-data-files": "1",
                },
            }
        ],
        "properties": {
            "write.format.default": "parquet",
            "write.parquet.compression-codec": "zstd",
            "format-compatibility": "iceberg-v2-demo",
        },
    }
    meta_file = meta_dir / "v1.metadata.json"
    meta_file.write_text(json.dumps(metadata, indent=2), encoding="utf-8")
    return {
        "table_name": table_name,
        "snapshot_id": snapshot_id,
        "record_count": table.num_rows,
        "metadata_file": str(meta_file),
    }
