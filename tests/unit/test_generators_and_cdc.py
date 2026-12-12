"""Unit tests for synthetic generator, Debezium CDC, Kafka topics, and Avro schemas."""

from __future__ import annotations

import json
from pathlib import Path

import pytest

from connectors.cdc_simulator import CdcOffsetState, emit_cdc_stream_with_tombstones
from connectors.kafka.admin import build_dlq_record, compute_partition_key, load_topic_definitions
from generators.engine import BankingDataGenerator
from generators.profiles import resolve_profile
from generators.stream import build_cdc_envelope, run_stream
from schemas.registry import (
    check_backward_compatibility,
    deserialize_confluent_avro,
    load_avro_schema,
    load_raw_avro_schema,
    serialize_confluent_avro,
)


@pytest.mark.unit
def test_deterministic_generator_and_anomalies(tmp_path: Path) -> None:
    profile = resolve_profile(transactions=500)
    gen1 = BankingDataGenerator(profile=profile, seed=42)
    m1 = gen1.generate_to_files(tmp_path / "run1", inject_anomalies=True)

    gen2 = BankingDataGenerator(profile=profile, seed=42)
    m2 = gen2.generate_to_files(tmp_path / "run2", inject_anomalies=True)

    assert m1["profile"]["transactions"] == 500
    assert m1["anomaly_counts"] == m2["anomaly_counts"]
    assert sum(m1["anomaly_counts"].values()) > 0
    assert (tmp_path / "run1" / "transactions.parquet").exists()
    assert (tmp_path / "run1" / "injected_anomalies.jsonl").exists()


@pytest.mark.unit
def test_avro_serialization_and_backward_compatibility() -> None:
    raw_v1 = load_raw_avro_schema("transaction_cdc_v1.avsc")
    raw_v2 = load_raw_avro_schema("transaction_cdc_v2.avsc")
    issues = check_backward_compatibility(raw_v1, raw_v2)
    assert issues == []

    # Verify breaking change detection
    broken_v2 = json.loads(json.dumps(raw_v2))
    broken_v2["fields"].append({"name": "mandatory_no_default", "type": "string"})
    assert len(check_backward_compatibility(raw_v1, broken_v2)) == 1

    schema_v1 = load_avro_schema("transaction_cdc_v1.avsc")
    schema_v2 = load_avro_schema("transaction_cdc_v2.avsc")
    payload = {
        "transaction_id": "tx-1",
        "idempotency_key": "idem-1",
        "reference_number": "TXN-1",
        "source_account_id": "acc-1",
        "destination_account_id": "acc-2",
        "customer_id": "cust-1",
        "branch_id": "br-1",
        "merchant_id": None,
        "transaction_type": "card_payment",
        "channel": "mobile_app",
        "currency": "QAR",
        "amount": "120.0000",
        "fee_amount": "0.0000",
        "usd_equivalent_amount": "32.9670",
        "status": "settled",
        "event_time": "2026-12-12T10:00:00Z",
        "updated_at": "2026-12-12T10:00:00Z",
    }
    envelope = {
        "schema_version": "1.0",
        "op": "c",
        "ts_ms": 1700000000000,
        "source": {
            "connector": "postgresql",
            "db": "banking_oltp",
            "schema": "public",
            "table": "transactions",
            "lsn": 1024,
            "txId": 100,
        },
        "before": None,
        "after": payload,
    }
    encoded = serialize_confluent_avro(envelope, schema_v1, schema_id=7)
    schema_id, decoded = deserialize_confluent_avro(
        encoded, writer_schema=schema_v1, reader_schema=schema_v2
    )
    assert schema_id == 7
    assert decoded["after"]["transaction_id"] == "tx-1"
    assert decoded["after"]["risk_flag_v2"] == "unassessed"


@pytest.mark.unit
def test_kafka_topics_dlq_and_tombstones(tmp_path: Path) -> None:
    topics = load_topic_definitions()
    names = {t["name"] for t in topics}
    assert {
        "banking.public.transactions",
        "banking.transactions.validated",
        "banking.transactions.dlq",
    }.issubset(names)

    dlq = build_dlq_record(
        "banking.public.transactions", "INVALID_CURRENCY", "XXX unsupported", {"id": "1"}
    )
    assert dlq["error_code"] == "INVALID_CURRENCY"
    assert compute_partition_key({"customer_id": "c-99", "transaction_id": "t-1"}) == "c-99"

    state_file = tmp_path / "cdc_offset.json"
    state = CdcOffsetState.load(state_file)
    events = [
        build_cdc_envelope({"transaction_id": "tx-1"}, op="c", lsn=100),
        build_cdc_envelope(
            {"transaction_id": "tx-1"}, op="d", lsn=116, before={"transaction_id": "tx-1"}
        ),
    ]
    frames = emit_cdc_stream_with_tombstones(events, state)
    assert len(frames) == 3  # insert + delete + tombstone
    assert frames[-1]["is_tombstone"] is True
    assert frames[-1]["value"] is None

    # Restart simulation: replaying same LSNs yields 0 new frames
    restarted = CdcOffsetState.load(state_file)
    assert emit_cdc_stream_with_tombstones(events, restarted) == []

    stream_summary = run_stream(
        rate=50, duration=1, mode="local", output_file=tmp_path / "stream.jsonl"
    )
    assert stream_summary["total_emitted"] == 50
