"""Deterministic CDC bridge and tombstone handler for local and integration modes."""

from __future__ import annotations

import json
from dataclasses import dataclass, field
from pathlib import Path
from typing import Any

from config.logging import get_logger
from generators.stream import build_cdc_envelope

logger = get_logger("connectors.cdc_simulator")


@dataclass
class CdcOffsetState:
    """Persistent Debezium-style offset tracker for connector restart recovery."""

    last_lsn: int = 0
    processed_count: int = 0
    tombstones_emitted: int = 0
    checkpoint_path: Path | None = None
    seen_lsns: set[int] = field(default_factory=set)

    def save(self) -> None:
        if self.checkpoint_path is None:
            return
        self.checkpoint_path.parent.mkdir(parents=True, exist_ok=True)
        self.checkpoint_path.write_text(
            json.dumps(
                {
                    "last_lsn": self.last_lsn,
                    "processed_count": self.processed_count,
                    "tombstones_emitted": self.tombstones_emitted,
                },
                indent=2,
            ),
            encoding="utf-8",
        )

    @classmethod
    def load(cls, path: Path) -> CdcOffsetState:
        if not path.exists():
            return cls(checkpoint_path=path)
        data = json.loads(path.read_text(encoding="utf-8"))
        return cls(
            last_lsn=int(data.get("last_lsn", 0)),
            processed_count=int(data.get("processed_count", 0)),
            tombstones_emitted=int(data.get("tombstones_emitted", 0)),
            checkpoint_path=path,
        )


def emit_cdc_stream_with_tombstones(
    events: list[dict[str, Any]],
    state: CdcOffsetState,
) -> list[dict[str, Any]]:
    """Transform CDC operations into Kafka key/value frames including delete tombstones.

    For every ``op == 'd'`` delete event, emits the Debezium delete envelope followed
    by a Kafka tombstone frame (``value=None``) keyed by the primary key so log
    compaction reclaims deleted keys downstream.
    """
    frames: list[dict[str, Any]] = []
    for idx, raw in enumerate(events, start=1):
        lsn = int(raw.get("source", {}).get("lsn") or (state.last_lsn + idx * 16))
        if lsn <= state.last_lsn:
            continue  # Resume safely after connector restart without duplicating committed LSNs

        op = raw.get("op", "c")
        if "source" not in raw:
            raw = build_cdc_envelope(raw, op=op, lsn=lsn)

        payload_ref = raw.get("after") or raw.get("before") or {}
        key = str(
            payload_ref.get("transaction_id") or payload_ref.get("customer_id") or f"lsn-{lsn}"
        )
        frames.append({"key": key, "value": raw, "lsn": lsn, "is_tombstone": False})
        if op == "d":
            frames.append({"key": key, "value": None, "lsn": lsn, "is_tombstone": True})
            state.tombstones_emitted += 1

        state.last_lsn = lsn
        state.processed_count += 1
        state.seen_lsns.add(lsn)

    state.save()
    return frames
