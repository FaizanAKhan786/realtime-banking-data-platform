"""Tests for Kafka Avro/JSON decoding, tombstone handling, and sink crash-retry safety."""

from __future__ import annotations

import json
from datetime import UTC, datetime
from pathlib import Path

import pytest

from config.settings import Settings
from generators.stream import build_cdc_envelope, generate_stream_event
from schemas.registry import load_avro_schema, serialize_confluent_avro
from spark_jobs.session import build_spark_session
from spark_jobs.streaming.pipeline import process_cdc_microbatch, replay_bronze_to_silver
from spark_jobs.transformations.cdc_processor import (
    decode_confluent_avro_to_json,
    parse_cdc_envelopes,
    validate_json_cdc_contract,
)


@pytest.mark.unit
def test_confluent_avro_v1_v2_and_json_contract_decoder() -> None:
    schema_v1 = load_avro_schema("transaction_cdc_v1.avsc")
    schema_v2 = load_avro_schema("transaction_cdc_v2.avsc")

    payload_v1 = {
        "transaction_id": "tx-avro-1",
        "idempotency_key": "idem-avro-1",
        "reference_number": "TXN-AVRO-1",
        "source_account_id": "acc-1",
        "destination_account_id": "acc-2",
        "customer_id": "cust-1",
        "branch_id": "br-1",
        "merchant_id": None,
        "transaction_type": "card_payment",
        "channel": "mobile_app",
        "currency": "QAR",
        "amount": "150.0000",
        "fee_amount": "0.0000",
        "usd_equivalent_amount": "41.2088",
        "status": "settled",
        "event_time": "2026-12-12T10:00:00Z",
        "updated_at": "2026-12-12T10:00:00Z",
    }
    env_v1 = {
        "schema_version": "1.0",
        "op": "c",
        "ts_ms": 1700000000000,
        "source": {
            "connector": "postgresql",
            "db": "banking_oltp",
            "schema": "public",
            "table": "transactions",
            "lsn": 2048,
            "txId": 200,
        },
        "before": None,
        "after": payload_v1,
    }
    wire_v1 = serialize_confluent_avro(env_v1, schema_v1, schema_id=1)
    decoded_v1_json = decode_confluent_avro_to_json(wire_v1)
    assert decoded_v1_json is not None
    ok, err = validate_json_cdc_contract(decoded_v1_json)
    assert ok is True and err is None

    payload_v2 = {**payload_v1, "device_fingerprint": "fp-xyz", "risk_flag_v2": "low_risk"}
    env_v2 = {**env_v1, "schema_version": "2.0", "after": payload_v2}
    wire_v2 = serialize_confluent_avro(env_v2, schema_v2, schema_id=2)
    decoded_v2_json = decode_confluent_avro_to_json(wire_v2)
    assert decoded_v2_json is not None
    parsed_v2 = json.loads(decoded_v2_json)
    assert parsed_v2["after"]["device_fingerprint"] == "fp-xyz"

    # Kafka tombstone (value=None or empty bytes)
    assert decode_confluent_avro_to_json(None) is None
    assert decode_confluent_avro_to_json(b"") is None

    # JSON contract failure cases
    assert validate_json_cdc_contract("{not-json")[0] is False
    assert validate_json_cdc_contract(json.dumps({"op": "x"}))[1] == "INVALID_CDC_OP"


@pytest.mark.integration
@pytest.mark.recovery
def test_crash_between_bronze_and_silver_and_controlled_replay(tmp_path: Path) -> None:
    """Verify idempotent Silver MERGE when crashing after Bronze write and before checkpoint."""
    import random

    cfg = Settings(
        execution_mode="lightweight",
        delta_base_path=tmp_path / "delta",
        checkpoint_base_path=tmp_path / "checkpoints",
        quarantine_base_path=tmp_path / "quarantine",
        spark_sql_shuffle_partitions=2,
    )
    spark = build_spark_session(app_name="SinkCrashRecoveryTest", settings=cfg)
    try:
        rng = random.Random(99)
        base = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
        events = [
            json.dumps(
                build_cdc_envelope(generate_stream_event(rng, i, base), op="c", lsn=500 + i * 10)
            )
            for i in range(1, 6)
        ]
        in_file = tmp_path / "cdc_batch.jsonl"
        in_file.write_text("\n".join(events) + "\n", encoding="utf-8")
        raw_df = spark.read.text(str(in_file)).withColumnRenamed("value", "raw_json")
        parsed_df = parse_cdc_envelopes(raw_df, json_col="raw_json")

        bronze = cfg.delta_base_path / "bronze" / "transactions_cdc"
        silver = cfg.delta_base_path / "silver" / "transactions"
        dlq = cfg.quarantine_base_path / "spark_dlq"
        gold_h = cfg.delta_base_path / "gold" / "hourly_currency_metrics"
        gold_c = cfg.delta_base_path / "gold" / "sliding_channel_metrics"
        for p in (bronze.parent, silver.parent, dlq, gold_h.parent):
            p.mkdir(parents=True, exist_ok=True)

        # 1. Crash AFTER Bronze append and BEFORE Silver merge
        with pytest.raises(
            RuntimeError, match="Simulated failure between Bronze write and Silver merge"
        ):
            process_cdc_microbatch(
                spark,
                parsed_df,
                batch_id=1,
                bronze_path=bronze,
                silver_path=silver,
                dlq_path=dlq,
                gold_hourly_path=gold_h,
                gold_channel_path=gold_c,
                simulate_crash_after_bronze=True,
            )

        # 2. Retry same uncommitted batch (and also simulate duplicate replay before checkpoint commit)
        stats_retry_1 = process_cdc_microbatch(
            spark,
            parsed_df,
            batch_id=1,
            bronze_path=bronze,
            silver_path=silver,
            dlq_path=dlq,
            gold_hourly_path=gold_h,
            gold_channel_path=gold_c,
        )
        stats_retry_2 = process_cdc_microbatch(
            spark,
            parsed_df,
            batch_id=1,
            bronze_path=bronze,
            silver_path=silver,
            dlq_path=dlq,
            gold_hourly_path=gold_h,
            gold_channel_path=gold_c,
        )
        assert stats_retry_1["silver_records_merged"] == 5
        assert stats_retry_2["silver_records_merged"] == 5

        # Bronze retains raw deliveries (3 writes * 5 = 15 raw rows), Silver has EXACTLY 5 unique business rows
        bronze_cnt = spark.read.format("delta").load(str(bronze)).count()
        silver_cnt = spark.read.format("delta").load(str(silver)).count()
        assert bronze_cnt == 15
        assert silver_cnt == 5

        # 3. Controlled replay from Bronze -> Silver remains idempotent
        replay_stats = replay_bronze_to_silver(spark, bronze, silver, dlq)
        assert replay_stats["replayed_valid"] == 5
        assert spark.read.format("delta").load(str(silver)).count() == 5
    finally:
        spark.stop()
