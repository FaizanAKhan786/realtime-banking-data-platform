"""Unit tests for Lake Formation RBAC governance, data contracts, Delta manifests, Iceberg snapshot, and AWS Glue helpers."""

from __future__ import annotations

import json
from decimal import Decimal
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from aws.glue.common import build_cloudwatch_emf_payload, parse_glue_args
from quality.governance import apply_lake_formation_access_control, validate_data_contract
from spark_jobs.session import build_spark_session
from storage.delta.manifest_exporter import export_redshift_snapshot_manifest
from storage.iceberg_demo import export_iceberg_compatible_snapshot


@pytest.mark.unit
def test_lake_formation_rbac_and_data_contract() -> None:
    rows = [
        {
            "transaction_id": "tx-1",
            "customer_id": "c-1",
            "source_account_id": "QA99000011112222",
            "country": "Qatar",
            "email": "aisha@example.com",
            "phone": "+97455551234",
            "national_id_masked": "290****1234",
            "currency": "QAR",
            "amount": "250.00",
            "usd_equivalent_amount": "68.68",
            "status": "settled",
        },
        {
            "transaction_id": "tx-2",
            "customer_id": "c-2",
            "source_account_id": "AE88000033334444",
            "country": "UAE",
            "email": "omar@example.com",
            "phone": "+971505551234",
            "national_id_masked": "784****9876",
            "currency": "AED",
            "amount": "500.00",
            "usd_equivalent_amount": "136.13",
            "status": "settled",
        },
    ]

    qa_rows = apply_lake_formation_access_control(rows, "role_qatar_analyst")
    assert len(qa_rows) == 1
    assert qa_rows[0]["country"] == "Qatar"
    assert qa_rows[0]["email"] == "***REDACTED***"
    assert "****" in qa_rows[0]["source_account_id"] or "2222" in qa_rows[0]["source_account_id"]

    bi_rows = apply_lake_formation_access_control(rows, "role_bi_viewer")
    assert len(bi_rows) == 2
    assert "national_id_masked" not in bi_rows[0]

    auditor_rows = apply_lake_formation_access_control(rows, "role_risk_compliance")
    assert auditor_rows[0]["email"] == "aisha@example.com"

    with pytest.raises(PermissionError):
        apply_lake_formation_access_control(rows, "unknown_role")

    contract_ok = validate_data_contract(rows)
    assert contract_ok["compliant"] is True
    assert contract_ok["violation_count"] == 0

    bad_rows = [{**rows[0], "currency": "INVALID", "amount": "-5.00"}]
    contract_bad = validate_data_contract(bad_rows)
    assert contract_bad["compliant"] is False
    assert contract_bad["violation_count"] == 2


@pytest.mark.unit
def test_delta_redshift_manifest_and_iceberg_export(tmp_path: Path) -> None:
    delta_dir = tmp_path / "delta_silver"
    log_dir = delta_dir / "_delta_log"
    log_dir.mkdir(parents=True)

    table1 = pa.table(
        {
            "transaction_id": ["tx-old"],
            "source_account_id": ["acc1"],
            "usd_equivalent_amount": [Decimal("999.0000")],
        }
    )
    table2 = pa.table(
        {
            "transaction_id": ["tx-1", "tx-2"],
            "source_account_id": ["acc1", "acc2"],
            "usd_equivalent_amount": [Decimal("100.5000"), Decimal("49.5000")],
        }
    )
    pq1 = tmp_path / "src1.parquet"
    pq2 = tmp_path / "src2.parquet"
    pq.write_table(table1, pq1)
    pq.write_table(table2, pq2)

    manifest_out = tmp_path / "redshift_copy.manifest"
    spark = build_spark_session(app_name="ManifestTest")
    try:
        spark.read.parquet(str(pq1)).write.format("delta").mode("overwrite").save(str(delta_dir))
        spark.read.parquet(str(pq2)).write.format("delta").mode("overwrite").save(str(delta_dir))

        res = export_redshift_snapshot_manifest(
            spark=spark,
            delta_table_path=delta_dir,
            manifest_output_path=manifest_out,
            s3_prefix_override="s3://demo-bucket/silver/transactions",
        )
        assert res["active_file_count"] >= 1
        assert res["validated_row_count"] == 2
        assert res["validated_usd_total"] == "150.0000"
    finally:
        spark.stop()

    manifest_json = json.loads(manifest_out.read_text(encoding="utf-8"))
    assert len(manifest_json["entries"]) >= 1
    assert manifest_json["entries"][0]["url"].startswith("s3://demo-bucket/silver/transactions/")

    src_pq = tmp_path / "sample.parquet"
    pq.write_table(table2, src_pq)
    ice_out = tmp_path / "iceberg_table"
    ice = export_iceberg_compatible_snapshot(
        parquet_source=src_pq, iceberg_table_dir=ice_out, table_name="transactions_iceberg"
    )
    assert Path(ice["metadata_file"]).exists()
    assert ice["record_count"] == 2


@pytest.mark.unit
def test_glue_common_helpers() -> None:
    args = parse_glue_args(["--JOB_NAME", "banking_test", "--SOURCE_PATH", "s3://b/k"])
    assert args["JOB_NAME"] == "banking_test"
    assert args["SOURCE_PATH"] == "s3://b/k"
    emf_str = build_cloudwatch_emf_payload(
        "BankingPlatform/Glue", {"rows_written": 50.0}, {"JobName": "banking_test"}
    )
    emf = json.loads(emf_str)
    assert emf["JobName"] == "banking_test"
    assert emf["rows_written"] == 50.0
