"""Real-time synthetic banking stream & Debezium CDC envelope emitter."""

from __future__ import annotations

import argparse
import json
import random
import time
import uuid
from datetime import UTC, datetime, timedelta
from decimal import Decimal
from pathlib import Path
from typing import Any

from config.logging import configure_logging, get_logger
from config.settings import SUPPORTED_CURRENCIES, get_settings
from database.ledger import DEFAULT_USD_RATES
from generators.engine import (
    CHANNEL_WEIGHTS,
    CHANNELS,
    STATUS_WEIGHTS,
    STATUSES,
    TX_TYPE_WEIGHTS,
    TX_TYPES,
)

logger = get_logger("generators.stream")


def build_cdc_envelope(
    record: dict[str, Any],
    op: str = "c",
    table: str = "transactions",
    lsn: int = 1000,
    before: dict[str, Any] | None = None,
) -> dict[str, Any]:
    """Build a Debezium PostgreSQL-compatible CDC envelope."""
    ts_ms = int(datetime.now(UTC).timestamp() * 1000)
    return {
        "schema_version": "1.0",
        "op": op,
        "ts_ms": ts_ms,
        "source": {
            "version": "2.7.3.Final",
            "connector": "postgresql",
            "name": "banking",
            "ts_ms": ts_ms,
            "db": "banking_oltp",
            "schema": "public",
            "table": table,
            "lsn": lsn,
            "txId": lsn // 10,
        },
        "before": before,
        "after": None if op == "d" else record,
    }


def generate_stream_event(rng: random.Random, seq: int, base_time: datetime) -> dict[str, Any]:
    """Create a deterministic single banking transaction event with occasional realistic anomalies."""
    cur = rng.choice(SUPPORTED_CURRENCIES)
    tx_type = rng.choices(TX_TYPES, weights=TX_TYPE_WEIGHTS, k=1)[0]
    channel = rng.choices(CHANNELS, weights=CHANNEL_WEIGHTS, k=1)[0]
    status = rng.choices(STATUSES, weights=STATUS_WEIGHTS, k=1)[0]
    amount = (Decimal(rng.randint(500, 150000)) / Decimal(100)).quantize(Decimal("0.0001"))
    usd_equiv = (amount * DEFAULT_USD_RATES[cur]).quantize(Decimal("0.0001"))
    ev_time = base_time + timedelta(milliseconds=seq * 2)
    tx_id = str(uuid.uuid5(uuid.NAMESPACE_DNS, f"stream-tx:{seq}"))
    return {
        "transaction_id": tx_id,
        "idempotency_key": f"stream-idem-{seq}",
        "reference_number": f"STR-{ev_time.strftime('%Y%m%d')}-{seq:08d}",
        "source_account_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"account:{(seq % 500) + 1}")),
        "destination_account_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"clearing:{cur}")),
        "customer_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"customer:{(seq % 200) + 1}")),
        "branch_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, "branch:QA-DOH-001")),
        "merchant_id": str(uuid.uuid5(uuid.NAMESPACE_DNS, f"merchant:{(seq % 50) + 1}"))
        if tx_type in ("card_payment", "merchant_payment")
        else None,
        "transaction_type": tx_type,
        "channel": channel,
        "currency": cur,
        "amount": str(amount),
        "fee_amount": "0.0000",
        "usd_equivalent_amount": str(usd_equiv),
        "status": status,
        "event_time": ev_time.isoformat().replace("+00:00", "Z"),
        "created_at": ev_time.isoformat().replace("+00:00", "Z"),
        "updated_at": ev_time.isoformat().replace("+00:00", "Z"),
    }


def run_stream(
    rate: int = 1000,
    duration: int = 10,
    mode: str = "local",
    seed: int = 42,
    output_file: Path | None = None,
) -> dict[str, Any]:
    """Emit banking CDC events at target events/sec for duration seconds."""
    settings = get_settings()
    rng = random.Random(seed)
    base_time = datetime.now(UTC)
    out_path = output_file or (settings.fixtures_path / "cdc_stream_events.jsonl")
    out_path.parent.mkdir(parents=True, exist_ok=True)

    producer = None
    if mode == "kafka":
        from confluent_kafka import Producer

        producer = Producer(
            {
                "bootstrap.servers": settings.kafka_bootstrap_servers,
                "compression.type": "lz4",
                "linger.ms": 10,
                "batch.size": 65536,
            }
        )

    total_emitted = 0
    start = time.perf_counter()
    seq = 0

    with out_path.open("w", encoding="utf-8") as fh:
        for _sec in range(duration):
            sec_start = time.perf_counter()
            for _ in range(rate):
                seq += 1
                rec = generate_stream_event(rng, seq, base_time)
                op = "u" if seq % 50 == 0 else ("d" if seq % 250 == 0 else "c")
                env = build_cdc_envelope(
                    rec,
                    op=op,
                    lsn=1_000_000 + seq * 16,
                    before=rec if op in ("u", "d") else None,
                )
                payload = json.dumps(env)
                if producer is not None:
                    producer.produce(
                        topic=f"{settings.kafka_topic_prefix}.transactions",
                        key=rec["customer_id"],
                        value=payload.encode("utf-8"),
                    )
                else:
                    fh.write(payload + "\n")
                total_emitted += 1
            if producer is not None:
                producer.poll(0)
            elapsed_sec = time.perf_counter() - sec_start
            if elapsed_sec < 1.0 and mode == "kafka":
                time.sleep(1.0 - elapsed_sec)

    if producer is not None:
        producer.flush(10)

    total_elapsed = max(time.perf_counter() - start, 0.001)
    summary = {
        "mode": mode,
        "target_rate_eps": rate,
        "duration_s": duration,
        "total_emitted": total_emitted,
        "achieved_eps": round(total_emitted / total_elapsed, 2),
        "elapsed_seconds": round(total_elapsed, 3),
        "output_file": str(out_path) if mode != "kafka" else None,
    }
    logger.info("stream_completed", **summary)
    return summary


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(prog="python -m generators.stream")
    parser.add_argument("--rate", type=int, default=1000, help="Target events per second.")
    parser.add_argument("--duration", type=int, default=5, help="Duration in seconds.")
    parser.add_argument("--mode", choices=["local", "kafka"], default="local")
    parser.add_argument("--seed", type=int, default=42)
    parser.add_argument("--output-file", type=Path, default=None)
    args = parser.parse_args(argv)

    configure_logging(get_settings().log_level)
    result = run_stream(
        rate=args.rate,
        duration=args.duration,
        mode=args.mode,
        seed=args.seed,
        output_file=args.output_file,
    )
    print(json.dumps(result, indent=2))
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
