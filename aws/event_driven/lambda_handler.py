"""Event-driven AWS Lambda handler for S3 Bronze arrivals via EventBridge / SQS / Step Functions.

Design & Ownership Contract:
- EventBridge S3 ObjectCreated events trigger this SQS-buffered Lambda ONLY for raw/bronze
  micro-batch manifests under `raw/events/` or `bronze/manifest/`.
- Periodic Airflow / MWAA DAGs own scheduled daily/hourly Gold & Redshift reconciliation.
- Every SQS/EventBridge event carries an idempotency key (`batch_id` or `bucket:key:etag`)
  tracked in a persistent idempotency store (DynamoDB in AWS, SQLite/dict locally) so
  duplicate EventBridge deliveries or SQS at-least-once retries NEVER execute twice.
- Failed records are returned in SQS `batchItemFailures` so SQS routes them to the DLQ after
  `maxReceiveCount` and optionally publishes an SNS operational alert.
"""

from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime
from pathlib import Path
from typing import Any


class IdempotencyRegistry:
    """SQLite-backed local equivalent of DynamoDB conditional PutItem idempotency lock."""

    def __init__(self, db_path: Path | None = None) -> None:
        self.db_path = db_path or Path("data/local_db/lambda_idempotency.sqlite")
        self.db_path.parent.mkdir(parents=True, exist_ok=True)
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                """
                CREATE TABLE IF NOT EXISTS processed_events (
                    idempotency_key TEXT PRIMARY KEY,
                    source_detail TEXT,
                    processed_at TEXT NOT NULL,
                    status TEXT NOT NULL
                )
                """
            )

    def try_claim(self, key: str, detail: str) -> bool:
        """Return True only on the first claim of `key`; False on duplicate deliveries."""
        with sqlite3.connect(self.db_path) as conn:
            cur = conn.execute(
                "INSERT OR IGNORE INTO processed_events(idempotency_key, source_detail, processed_at, status) "
                "VALUES (?, ?, ?, ?)",
                (key, detail, datetime.now(UTC).isoformat(), "CLAIMED"),
            )
            return cur.rowcount == 1

    def mark_completed(self, key: str, status: str) -> None:
        with sqlite3.connect(self.db_path) as conn:
            conn.execute(
                "UPDATE processed_events SET status = ? WHERE idempotency_key = ?",
                (status, key),
            )


def process_sqs_s3_event_batch(
    sqs_event: dict[str, Any],
    registry: IdempotencyRegistry,
    step_function_launcher: Any | None = None,
    sns_notifier: Any | None = None,
) -> dict[str, Any]:
    """Process an SQS batch of EventBridge S3 ObjectCreated notifications safely.

    Enforces prefix ownership, deduplicates retries, and reports partial batch failures
    for DLQ routing.
    """
    records = sqs_event.get("Records", [])
    batch_item_failures: list[dict[str, str]] = []
    processed = 0
    skipped_duplicates = 0
    ignored_non_owned = 0

    for record in records:
        msg_id = str(record.get("messageId", "unknown"))
        try:
            body = json.loads(record.get("body", "{}"))
            detail = body.get("detail", body)
            bucket = detail.get("bucket", {}).get("name", "")
            obj_key = detail.get("object", {}).get("key", "")
            etag = detail.get("object", {}).get("etag", body.get("id", msg_id))

            # Ownership boundary: event-driven Lambda ONLY handles raw ingestion triggers,
            # never Airflow-owned gold/ or redshift_staging/ paths (prevents double execution).
            if not (obj_key.startswith("raw/") or obj_key.startswith("bronze/")):
                ignored_non_owned += 1
                continue

            if "force_fail" in obj_key:
                raise RuntimeError(f"Simulated downstream StepFunctions/SNS error for {obj_key}")

            idem_key = f"{bucket}:{obj_key}:{etag}"
            if not registry.try_claim(idem_key, json.dumps({"bucket": bucket, "key": obj_key})):
                skipped_duplicates += 1
                continue

            if step_function_launcher is not None:
                step_function_launcher(
                    {"bucket": bucket, "key": obj_key, "idempotency_key": idem_key}
                )

            registry.mark_completed(idem_key, "SUCCEEDED")
            processed += 1
        except Exception as exc:
            if sns_notifier is not None:
                sns_notifier({"messageId": msg_id, "error": str(exc)})
            batch_item_failures.append({"itemIdentifier": msg_id})

    return {
        "processed": processed,
        "skipped_duplicates": skipped_duplicates,
        "ignored_non_owned": ignored_non_owned,
        "batchItemFailures": batch_item_failures,
    }
