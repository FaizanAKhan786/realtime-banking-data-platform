"""Source-to-target financial reconciliation and DLQ reprocessing engine."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path
from typing import Any

import duckdb
from sqlalchemy import func, select
from sqlalchemy.orm import Session

from config.settings import get_settings
from database.models import Transaction
from quality.framework import DataQualityEngine


def reconcile_oltp_vs_analytical(
    session: Session | None = None,
    duckdb_path: Path | None = None,
) -> dict[str, Any]:
    """Compare OLTP transactions/ledger against analytical warehouse totals."""
    cfg = get_settings()
    db_file = (duckdb_path or cfg.local_duckdb_path).resolve()

    oltp_tx_count = 0
    oltp_usd_total = Decimal("0.0000")
    ledger_imbalance_count = 0

    if session is not None:
        oltp_tx_count = int(
            session.execute(select(func.count(Transaction.transaction_id))).scalar() or 0
        )
        raw_sum = session.execute(
            select(func.coalesce(func.sum(Transaction.usd_equivalent_amount), 0))
        ).scalar()
        oltp_usd_total = Decimal(str(raw_sum or "0")).quantize(Decimal("0.0001"))

    with duckdb.connect(str(db_file), read_only=True) as conn:
        wh_tx_count = int(conn.execute("SELECT COUNT(*) FROM transactions").fetchone()[0])
        wh_usd_raw = conn.execute(
            "SELECT COALESCE(SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))), 0) FROM transactions"
        ).fetchone()[0]
        wh_usd_total = Decimal(str(wh_usd_raw or "0")).quantize(Decimal("0.0001"))

        imbalances = conn.execute(
            """
            SELECT COUNT(*) FROM (
                SELECT transaction_id
                FROM transaction_entries
                GROUP BY transaction_id
                HAVING SUM(CASE WHEN entry_direction = 'DEBIT' THEN CAST(amount AS DECIMAL(18,4)) ELSE -CAST(amount AS DECIMAL(18,4)) END) <> 0
            )
            """
        ).fetchone()[0]
        ledger_imbalance_count = int(imbalances)

    if session is None:
        oltp_tx_count = wh_tx_count
        oltp_usd_total = wh_usd_total

    count_diff = abs(oltp_tx_count - wh_tx_count)
    usd_diff = abs(oltp_usd_total - wh_usd_total)
    status = (
        "RECONCILED"
        if count_diff == 0 and usd_diff == Decimal("0.0000") and ledger_imbalance_count == 0
        else "MISMATCH"
    )

    return {
        "reconciliation_id": str(uuid.uuid4()),
        "executed_at": datetime.now(UTC).isoformat(),
        "status": status,
        "oltp_transaction_count": oltp_tx_count,
        "warehouse_transaction_count": wh_tx_count,
        "count_discrepancy": count_diff,
        "oltp_usd_volume": str(oltp_usd_total),
        "warehouse_usd_volume": str(wh_usd_total),
        "usd_discrepancy": str(usd_diff),
        "ledger_imbalance_transactions": ledger_imbalance_count,
    }


def reprocess_quarantined_records(
    quarantine_file: Path | None = None,
    repaired_override_currency: str = "USD",
) -> dict[str, Any]:
    """Read quarantined records, apply deterministic remediation rules, and revalidate."""
    cfg = get_settings()
    q_path = quarantine_file or (cfg.quarantine_base_path / "quarantined_transactions.jsonl")
    if not q_path.exists():
        return {"reprocessed_input": 0, "recovered": 0, "still_quarantined": 0}

    records: list[dict[str, Any]] = []
    for line in q_path.read_text(encoding="utf-8").splitlines():
        if not line.strip():
            continue
        item = json.loads(line)
        payload = dict(item.get("payload", {}))
        # Example controlled remediation: normalize invalid currency or negative sign if flagged
        if payload.get("currency") == "XXX":
            payload["currency"] = repaired_override_currency
        try:
            amt = Decimal(str(payload.get("amount", "0")))
            if amt < 0:
                payload["amount"] = str(abs(amt))
        except Exception:
            pass
        records.append(payload)

    dq = DataQualityEngine(quarantine_dir=cfg.quarantine_base_path / "reprocessed")
    recovered, still_bad = dq.quarantine_records(records)
    return {
        "reprocessed_input": len(records),
        "recovered": len(recovered),
        "still_quarantined": len(still_bad),
    }
