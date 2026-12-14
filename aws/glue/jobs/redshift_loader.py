"""Glue Job 8: Manifest-controlled Redshift staging export and validation."""

from __future__ import annotations

from pathlib import Path

from pyspark.sql import SparkSession

from aws.glue.common import run_glue_job
from storage.delta.manifest_exporter import export_redshift_snapshot_manifest


def run_redshift_loader(spark: SparkSession, args: dict[str, str]) -> dict[str, str | int]:
    silver_path = Path(args.get("SILVER_PATH", "data/delta/silver/transactions_glue"))
    manifest_out = Path(
        args.get("MANIFEST_PATH", "data/delta/manifests/redshift_transactions.manifest.json")
    )
    s3_prefix = args.get("S3_PREFIX_OVERRIDE")
    return export_redshift_snapshot_manifest(
        spark=spark,
        delta_table_path=silver_path,
        manifest_output_path=manifest_out,
        s3_prefix_override=s3_prefix,
        min_expected_rows=int(args.get("MIN_ROWS", "1")),
    )


if __name__ == "__main__":
    run_glue_job("banking-redshift-loader", run_redshift_loader)
