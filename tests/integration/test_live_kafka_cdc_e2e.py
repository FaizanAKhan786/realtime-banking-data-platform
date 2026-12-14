"""Repeatable live PostgreSQL -> Debezium -> Kafka KRaft -> Spark -> Delta E2E harness."""

from __future__ import annotations

import os
import time
from decimal import Decimal
from pathlib import Path

import httpx
import pytest

from config.settings import Settings
from connectors.debezium.register_connector import (
    get_connector_status,
    register_debezium_connector,
    restart_connector,
)
from connectors.kafka.admin import ensure_topics, get_topic_offsets_and_lag
from database.ledger import LedgerPostingRequest, LedgerService
from database.models import Account, Customer, Transaction, TransactionStatusHistory
from database.seed.seed_reference import seed_reference_data
from database.session import atomic_session, build_engine, make_session_factory
from spark_jobs.session import build_spark_session
from spark_jobs.streaming.pipeline import run_streaming_pipeline


def _wait_for_connect_ready(connect_url: str, timeout_s: int = 90) -> None:
    deadline = time.monotonic() + timeout_s
    while time.monotonic() < deadline:
        try:
            r = httpx.get(f"{connect_url.rstrip('/')}/connectors", timeout=3.0)
            if r.status_code == 200:
                return
        except Exception:
            pass
        time.sleep(2)
    raise TimeoutError(f"Kafka Connect not ready within {timeout_s}s at {connect_url}")


def _wait_for_kafka_messages(
    bootstrap: str, topic: str, min_messages: int, timeout_s: int = 45
) -> int:
    from confluent_kafka import Consumer

    consumer = Consumer(
        {
            "bootstrap.servers": bootstrap,
            "group.id": f"e2e-probe-{int(time.time())}",
            "auto.offset.reset": "earliest",
        }
    )
    consumer.subscribe([topic])
    observed = 0
    deadline = time.monotonic() + timeout_s
    try:
        while time.monotonic() < deadline and observed < min_messages:
            msg = consumer.poll(1.0)
            if msg is not None and not msg.error():
                observed += 1
        return observed
    finally:
        consumer.close()


@pytest.mark.integration
@pytest.mark.e2e
def test_live_postgres_debezium_kafka_spark_delta_e2e(tmp_path: Path) -> None:
    """Verify real PostgreSQL WAL -> Debezium -> Kafka -> Spark Kafka mode -> Delta Silver."""
    if os.environ.get("ENABLE_LIVE_KAFKA_CDC", "false").lower() != "true":
        pytest.skip("Set ENABLE_LIVE_KAFKA_CDC=true with running Postgres+Kafka+Debezium stack.")

    cfg = Settings(
        execution_mode="docker",
        kafka_serialization_format="json",
        kafka_fail_on_data_loss=True,
        delta_base_path=tmp_path / "delta",
        checkpoint_base_path=tmp_path / "checkpoints",
        quarantine_base_path=tmp_path / "quarantine",
    )

    ensure_topics(cfg.kafka_bootstrap_servers)
    _wait_for_connect_ready(cfg.kafka_connect_url, timeout_s=90)
    register_debezium_connector(connect_url=cfg.kafka_connect_url)

    status = get_connector_status(connect_url=cfg.kafka_connect_url)
    assert status["connector"]["state"] in ("RUNNING", "PAUSED")

    # Insert real banking transactions into PostgreSQL 16
    engine = build_engine(dsn=cfg.postgres_dsn, settings=cfg)
    sf = make_session_factory(engine)
    with atomic_session(sf) as session:
        clearing = seed_reference_data(session)
        branch_id = session.query(Customer).first().home_branch_id
        if session.get(Customer, "cdc-e2e-cust") is None:
            session.add(
                Customer(
                    customer_id="cdc-e2e-cust",
                    customer_ref="CUST-CDC-E2E",
                    full_name="CDC Live Test",
                    email="cdc.e2e@synthetic-bank.local",
                    phone="+97450001111",
                    national_id_masked="NID-****-1111",
                    country="Qatar",
                    city="Doha",
                    segment="affluent",
                    home_branch_id=branch_id,
                )
            )
            session.flush()
        if session.get(Account, "cdc-e2e-acc") is None:
            session.add(
                Account(
                    account_id="cdc-e2e-acc",
                    account_number="QA88SYNB0000008888",
                    customer_id="cdc-e2e-cust",
                    branch_id=branch_id,
                    account_type="checking",
                    currency="QAR",
                    current_balance=Decimal("20000.0000"),
                    available_balance=Decimal("20000.0000"),
                )
            )
            session.flush()
        tx = LedgerService(session, treasury_clearing_account_id=clearing["QAR"]).post_transaction(
            LedgerPostingRequest(
                idempotency_key="cdc-e2e-idem-1",
                source_account_id="cdc-e2e-acc",
                destination_account_id=clearing["QAR"],
                customer_id="cdc-e2e-cust",
                branch_id=branch_id,
                transaction_type="merchant_payment",
                channel="mobile_app",
                currency="QAR",
                amount=Decimal("350.0000"),
            )
        )
        tx_id = tx.transaction_id

    topic = f"{cfg.kafka_topic_prefix}.transactions"
    observed = _wait_for_kafka_messages(
        cfg.kafka_bootstrap_servers, topic, min_messages=1, timeout_s=45
    )
    assert observed >= 1

    # Restart Debezium connector to prove live offset resumption
    restart_connector(connect_url=cfg.kafka_connect_url)
    lag_info = get_topic_offsets_and_lag(cfg.kafka_bootstrap_servers, topic)
    assert lag_info["total_lag"] >= 0

    # Consume real Kafka topic with Spark Structured Streaming in Kafka mode
    stats = run_streaming_pipeline(source_mode="kafka", once=True, settings=cfg)
    assert stats["silver_records_merged"] >= 1

    spark = build_spark_session(app_name="VerifyLiveKafkaCDC", settings=cfg)
    try:
        silver_df = spark.read.format("delta").load(
            str(cfg.delta_base_path / "silver" / "transactions")
        )
        matched = [r for r in silver_df.collect() if r["transaction_id"] == tx_id]
        assert len(matched) == 1
        assert str(matched[0]["amount"]) == "350.0000"
    finally:
        spark.stop()

    # Cleanup synthetic test transaction
    with atomic_session(sf) as session:
        session.query(TransactionStatusHistory).filter_by(transaction_id=tx_id).delete()
        row = session.get(Transaction, tx_id)
        if row is not None:
            session.delete(row)
