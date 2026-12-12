"""Controlled failure & recovery tests for CDC, Redis, DLQ, and Spark/Delta."""

from __future__ import annotations

from datetime import UTC, datetime
from pathlib import Path

import pytest

from config.settings import Settings
from connectors.cdc_simulator import CdcOffsetState, emit_cdc_stream_with_tombstones
from generators.stream import build_cdc_envelope, generate_stream_event
from quality.framework import DataQualityEngine
from quality.reconciliation import reprocess_quarantined_records
from storage.redis.cache import AnalyticsCache


@pytest.mark.recovery
def test_redis_unavailability_falls_back_gracefully() -> None:
    cfg = Settings(execution_mode="docker", redis_host="127.0.0.1", redis_port=59999)
    cache = AnalyticsCache(settings=cfg)
    assert cache.backend_name == "in_memory_fallback"
    cache.set_json("recovery:key", {"status": "ok"}, ttl=30)
    assert cache.get_json("recovery:key") == {"status": "ok"}


@pytest.mark.recovery
def test_cdc_connector_restart_and_historical_replay(tmp_path: Path) -> None:
    ckpt = tmp_path / "connector_offsets.json"
    state1 = CdcOffsetState.load(ckpt)

    import random

    rng = random.Random(7)
    base = datetime(2026, 12, 12, 12, 0, tzinfo=UTC)
    batch1 = [
        build_cdc_envelope(generate_stream_event(rng, i, base), op="c", lsn=1000 + i * 10)
        for i in range(1, 6)
    ]
    batch2 = [
        build_cdc_envelope(generate_stream_event(rng, i, base), op="c", lsn=1000 + i * 10)
        for i in range(4, 9)
    ]

    frames1 = emit_cdc_stream_with_tombstones(batch1, state1)
    assert len(frames1) == 5

    # Simulate connector restart reloading offset checkpoint and receiving overlapping LSNs 4,5 plus new 6,7,8
    state2 = CdcOffsetState.load(ckpt)
    frames2 = emit_cdc_stream_with_tombstones(batch2, state2)
    assert len(frames2) == 3  # Only LSNs 6,7,8 emitted; 0 duplicates!
    assert state2.last_lsn == 1080


@pytest.mark.recovery
def test_invalid_events_dlq_and_controlled_reprocessing(tmp_path: Path) -> None:
    q_dir = tmp_path / "q"
    dq = DataQualityEngine(quarantine_dir=q_dir)
    events = [
        {
            "transaction_id": "t-ok",
            "currency": "AED",
            "transaction_type": "deposit",
            "channel": "api_gateway",
            "status": "settled",
            "amount": "500.00",
        },
        {
            "transaction_id": "t-bad",
            "currency": "XXX",
            "transaction_type": "deposit",
            "channel": "api_gateway",
            "status": "settled",
            "amount": "-100.00",
        },
    ]
    valid, quarantined = dq.quarantine_records(events)
    assert len(valid) == 1
    assert len(quarantined) == 1

    res = reprocess_quarantined_records(quarantine_file=q_dir / "quarantined_transactions.jsonl")
    assert res["recovered"] == 1
    assert res["still_quarantined"] == 0
