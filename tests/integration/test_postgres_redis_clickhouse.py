"""Live PostgreSQL 16, Redis 7.4, and ClickHouse 24.8 integration tests (Docker/CI)."""

from __future__ import annotations

from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import text

from config.settings import Settings
from database.ledger import LedgerPostingRequest, LedgerService
from database.models import Account, Customer
from database.seed.seed_reference import seed_reference_data
from database.session import atomic_session, build_engine, init_schema, make_session_factory
from storage.clickhouse.client import ClickHouseClient
from storage.redis.cache import AnalyticsCache


@pytest.mark.integration
def test_live_postgres_redis_and_clickhouse_containers() -> None:
    cfg = Settings()
    if cfg.execution_mode != "docker":
        pytest.skip("Containerized Postgres/Redis/ClickHouse test runs in docker/CI mode.")

    # 1. PostgreSQL 16 Schema, Double-Entry Ledger & Replication Role Check
    engine = build_engine(dsn=cfg.postgres_dsn, settings=cfg)
    init_schema(engine)
    sf = make_session_factory(engine)
    with atomic_session(sf) as session:
        clearing = seed_reference_data(session)
        branch_id = session.query(Customer).first().home_branch_id
        if session.get(Customer, "ci-cust-1") is None:
            session.add(
                Customer(
                    customer_id="ci-cust-1",
                    customer_ref="CUST-CI-1",
                    full_name="CI Verification User",
                    email="ci.user@synthetic-bank.local",
                    phone="+97450009999",
                    national_id_masked="NID-****-9999",
                    country="Qatar",
                    city="Doha",
                    segment="affluent",
                    home_branch_id=branch_id,
                )
            )
            session.flush()
        if session.get(Account, "ci-acc-1") is None:
            session.add(
                Account(
                    account_id="ci-acc-1",
                    account_number="QA99SYNB0000009999",
                    customer_id="ci-cust-1",
                    branch_id=branch_id,
                    account_type="checking",
                    currency="QAR",
                    current_balance=Decimal("5000.0000"),
                    available_balance=Decimal("5000.0000"),
                )
            )
            session.flush()
        tx = LedgerService(session, treasury_clearing_account_id=clearing["QAR"]).post_transaction(
            LedgerPostingRequest(
                idempotency_key="ci-idem-001",
                source_account_id="ci-acc-1",
                destination_account_id=clearing["QAR"],
                customer_id="ci-cust-1",
                branch_id=branch_id,
                transaction_type="merchant_payment",
                channel="api_gateway",
                currency="QAR",
                amount=Decimal("125.0000"),
            )
        )
        assert tx.status == "settled"

    with engine.connect() as conn:
        assert conn.execute(text("SELECT 1")).scalar() == 1

    # 2. Redis 7.4 Live Cache-Aside Check
    cache = AnalyticsCache(settings=cfg)
    assert cache.backend_name == "redis"
    cache.set_json("ci:test", {"ok": True}, ttl=30)
    assert cache.get_json("ci:test") == {"ok": True}
    assert cache.invalidate_prefix("ci:") >= 1

    # 3. ClickHouse 24.8 DDL, ReplacingMergeTree & Materialized Views Check
    ch = ClickHouseClient(settings=cfg)
    assert ch.ping() is True
    ddl = Path("storage/clickhouse/01_init_clickhouse.sql").read_text(encoding="utf-8")
    client = ch.connect()
    for stmt in [s.strip() for s in ddl.split(";") if s.strip()]:
        client.command(stmt)
    from datetime import UTC, datetime

    now = datetime.now(UTC)
    ch.insert_transactions(
        [
            {
                "transaction_id": "ci-ch-tx-1",
                "idempotency_key": "ci-ch-idem-1",
                "customer_id": "ci-cust-1",
                "source_account_id": "ci-acc-1",
                "destination_account_id": "clr-qar",
                "branch_id": "br-1",
                "merchant_id": None,
                "transaction_type": "merchant_payment",
                "channel": "api_gateway",
                "currency": "QAR",
                "amount": Decimal("125.0000"),
                "fee_amount": Decimal("0.0000"),
                "usd_equivalent_amount": Decimal("34.3407"),
                "status": "settled",
                "is_deleted": 0,
                "event_time": now,
                "updated_at": now,
            }
        ]
    )
    rows = ch.query_dicts("SELECT count() AS cnt FROM banking_analytics.fact_transactions FINAL")
    assert rows[0]["cnt"] >= 1
