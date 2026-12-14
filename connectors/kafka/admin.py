"""Kafka KRaft topic provisioning, consumer lag inspection, and DLQ publishing."""

from __future__ import annotations

import json
import uuid
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import yaml

from config.logging import get_logger
from monitoring.metrics import DLQ_EVENTS_TOTAL, KAFKA_CONSUMER_LAG

logger = get_logger("connectors.kafka")

TOPICS_CONFIG_PATH = Path(__file__).resolve().parent / "topics.yaml"


def load_topic_definitions(path: Path = TOPICS_CONFIG_PATH) -> list[dict[str, Any]]:
    """Load declarative Kafka topic topology from YAML."""
    data = yaml.safe_load(path.read_text(encoding="utf-8"))
    return list(data.get("topics", []))


def ensure_topics(bootstrap_servers: str, replication_override: int | None = None) -> list[str]:
    """Idempotently create all platform Kafka topics via AdminClient."""
    from confluent_kafka.admin import AdminClient, NewTopic

    admin = AdminClient({"bootstrap.servers": bootstrap_servers})
    existing = set(admin.list_topics(timeout=10).topics.keys())
    defs = load_topic_definitions()
    to_create = []
    for item in defs:
        if item["name"] not in existing:
            rf = replication_override or item.get("replication_factor", 1)
            to_create.append(
                NewTopic(
                    topic=item["name"],
                    num_partitions=int(item["partitions"]),
                    replication_factor=int(rf),
                    config={k: str(v) for k, v in item.get("config", {}).items()},
                )
            )
    created: list[str] = []
    if to_create:
        futures = admin.create_topics(to_create)
        for topic_name, fut in futures.items():
            fut.result(timeout=15)
            created.append(topic_name)
    logger.info("kafka_topics_ensured", created=created, total_defined=len(defs))
    return created


def get_topic_offsets_and_lag(
    bootstrap_servers: str,
    topic: str,
    consumer_group: str = "banking-spark-streaming",
) -> dict[str, Any]:
    """Inspect partition watermarks and consumer lag for a topic and consumer group."""
    from confluent_kafka import Consumer, TopicPartition

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap_servers,
            "group.id": consumer_group,
            "enable.auto.commit": False,
        }
    )
    try:
        meta = consumer.list_topics(topic=topic, timeout=10)
        topic_meta = meta.topics.get(topic)
        if topic_meta is None:
            return {"topic": topic, "total_lag": 0, "partitions": []}

        partitions = [TopicPartition(topic, pid) for pid in sorted(topic_meta.partitions.keys())]
        committed = consumer.committed(partitions, timeout=10)
        total_lag = 0
        details: list[dict[str, int]] = []
        for tp in committed:
            low, high = consumer.get_watermark_offsets(tp, timeout=10)
            curr = max(0, tp.offset) if tp.offset >= 0 else 0
            lag = max(0, high - curr)
            total_lag += lag
            details.append(
                {"partition": tp.partition, "low": low, "high": high, "committed": curr, "lag": lag}
            )

        KAFKA_CONSUMER_LAG.labels(topic=topic, consumer_group=consumer_group).set(total_lag)
        return {
            "topic": topic,
            "consumer_group": consumer_group,
            "total_lag": total_lag,
            "partitions": details,
        }
    finally:
        consumer.close()


def publish_dlq_event(
    bootstrap_servers: str,
    source_topic: str,
    error_code: str,
    error_message: str,
    raw_payload: Any,
    dlq_topic: str = "banking.transactions.dlq",
) -> dict[str, Any]:
    """Publish a failed event envelope to the Kafka dead-letter queue topic."""
    from confluent_kafka import Producer

    dlq_record = build_dlq_record(source_topic, error_code, error_message, raw_payload)
    producer = Producer({"bootstrap.servers": bootstrap_servers})
    producer.produce(
        topic=dlq_topic,
        key=dlq_record["dlq_id"].encode("utf-8"),
        value=json.dumps(dlq_record).encode("utf-8"),
    )
    producer.flush(10)
    DLQ_EVENTS_TOTAL.labels(reason=error_code).inc()
    return dlq_record


def build_dlq_record(
    source_topic: str,
    error_code: str,
    error_message: str,
    raw_payload: Any,
    retry_count: int = 0,
) -> dict[str, Any]:
    """Construct a structured dead-letter queue record."""
    return {
        "dlq_id": str(uuid.uuid4()),
        "source_topic": source_topic,
        "error_code": error_code,
        "error_message": error_message,
        "failed_at": datetime.now(UTC).isoformat().replace("+00:00", "Z"),
        "retry_count": retry_count,
        "raw_payload": raw_payload if isinstance(raw_payload, str) else json.dumps(raw_payload),
    }


def compute_partition_key(record: dict[str, Any]) -> str:
    """Deterministic partition key preserving per-customer/account causal ordering."""
    return str(
        record.get("customer_id") or record.get("source_account_id") or record.get("transaction_id")
    )
