"""Integration & E2E tests executing real PySpark 3.5.3 + Delta Lake 3.2.1 streaming."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from pathlib import Path

import pytest

from config.settings import Settings
from generators.stream import build_cdc_envelope, generate_stream_event
from spark_jobs.session import build_spark_session
from spark_jobs.streaming.pipeline import run_streaming_pipeline
from storage.delta.manager import get_table_history, read_time_travel


@pytest.mark.integration
@pytest.mark.e2e
def test_spark_structured_streaming_bronze_silver_gold_and_time_travel(tmp_path: Path) -> None:
    import random

    cfg = Settings(
        execution_mode="lightweight",
        delta_base_path=tmp_path / "delta",
        checkpoint_base_path=tmp_path / "checkpoints",
        quarantine_base_path=tmp_path / "quarantine",
        fixtures_path=tmp_path / "fixtures",
        spark_sql_shuffle_partitions=2,
    )
    in_dir = tmp_path / "stream_in"
    in_dir.mkdir(parents=True, exist_ok=True)

    rng = random.Random(42)
    base = datetime(2026, 12, 12, 10, 0, 0, tzinfo=UTC)

    # Batch 1: valid events + duplicate + 1 invalid event for DLQ
    ev1 = generate_stream_event(rng, 1, base)
    ev2 = generate_stream_event(rng, 2, base)
    ev2_newer = {
        **ev2,
        "status": "settled",
        "updated_at": (base + timedelta(minutes=5)).isoformat().replace("+00:00", "Z"),
    }
    ev2_stale = {
        **ev2,
        "status": "failed",
        "updated_at": (base + timedelta(minutes=1)).isoformat().replace("+00:00", "Z"),
    }
    ev_bad = {**generate_stream_event(rng, 3, base), "currency": "XXX", "amount": "-10.00"}

    lines1 = [
        json.dumps(build_cdc_envelope(ev1, op="c", lsn=100)),
        json.dumps(build_cdc_envelope(ev2_newer, op="u", lsn=200)),
        json.dumps(
            build_cdc_envelope(ev2_stale, op="u", lsn=150)
        ),  # Out-of-order stale update must NOT overwrite newer
        json.dumps(build_cdc_envelope(ev2_newer, op="u", lsn=200)),  # Duplicate delivery
        json.dumps(build_cdc_envelope(ev_bad, op="c", lsn=300)),  # Invalid -> DLQ
    ]
    (in_dir / "batch_01.jsonl").write_text("\n".join(lines1) + "\n", encoding="utf-8")

    stats1 = run_streaming_pipeline(source_mode="file", input_dir=in_dir, once=True, settings=cfg)
    assert stats1["silver_records_merged"] == 2
    assert stats1["dlq_records"] == 1

    # Batch 2: Delete tombstone on ev1 (triggers Delta MERGE version 1)
    ev1_del = {
        **ev1,
        "updated_at": (base + timedelta(minutes=10)).isoformat().replace("+00:00", "Z"),
    }
    (in_dir / "batch_02.jsonl").write_text(
        json.dumps(build_cdc_envelope(ev1_del, op="d", lsn=400, before=ev1_del)) + "\n",
        encoding="utf-8",
    )
    run_streaming_pipeline(source_mode="file", input_dir=in_dir, once=True, settings=cfg)

    spark = build_spark_session(app_name="VerifyDeltaE2E", settings=cfg)
    try:
        silver_path = cfg.delta_base_path / "silver" / "transactions"
        silver_df = spark.read.format("delta").load(str(silver_path))
        rows = {r["transaction_id"]: r for r in silver_df.collect()}

        assert len(rows) == 2
        assert (
            rows[ev2["transaction_id"]]["status"] == "settled"
        )  # Stale update did NOT overwrite settled
        assert rows[ev1["transaction_id"]]["is_deleted"] is True  # Delete tombstone applied

        # Verify Delta Time Travel (version 0 had is_deleted == False)
        history = get_table_history(spark, silver_path)
        assert len(history) >= 2
        v0_df = read_time_travel(spark, silver_path, version=0)
        v0_rows = {r["transaction_id"]: r for r in v0_df.collect()}
        assert v0_rows[ev1["transaction_id"]]["is_deleted"] is False

        # Verify Gold aggregations materialized
        gold_hourly = spark.read.format("delta").load(
            str(cfg.delta_base_path / "gold" / "hourly_currency_metrics")
        )
        assert gold_hourly.count() >= 1
    finally:
        spark.stop()
