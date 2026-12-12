"""Unit tests for the 13-table banking ORM schema, double-entry ledger, and idempotency."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import pytest
from sqlalchemy import inspect

from database.ledger import (
    LedgerInvariantError,
    LedgerPostingRequest,
    LedgerService,
    quantize_money,
    validate_balanced_entries,
)
from database.models import Account, Customer, Transaction, TransactionEntry
from database.seed.seed_reference import seed_reference_data
from database.session import atomic_session, build_engine, init_schema, make_session_factory


@pytest.mark.unit
def test_13_tables_created_and_ledger_invariants(tmp_path: Path) -> None:
    db_path = tmp_path / "test_banking.sqlite"
    engine = build_engine(dsn=f"sqlite:///{db_path.as_posix()}")
    init_schema(engine)

    tables = set(inspect(engine).get_table_names())
    expected = {
        "branches",
        "customers",
        "accounts",
        "merchants",
        "beneficiaries",
        "cards",
        "exchange_rates",
        "transactions",
        "transaction_entries",
        "loans",
        "loan_payments",
        "transaction_status_history",
        "audit_events",
    }
    assert expected.issubset(tables)

    sf = make_session_factory(engine)
    with atomic_session(sf) as session:
        clearing = seed_reference_data(session)
        assert set(clearing.keys()) == {"QAR", "AED", "SAR", "INR", "USD", "EUR", "GBP"}

        branch_id = session.query(Customer).first().home_branch_id
        cust = Customer(
            customer_id="cust-1",
            customer_ref="CUST-0001",
            full_name="Amina Al-Mansoor",
            email="amina@synthetic-bank.local",
            phone="+97450000001",
            national_id_masked="NID-****-0001",
            country="Qatar",
            city="Doha",
            segment="affluent",
            home_branch_id=branch_id,
        )
        session.add(cust)
        session.flush()

        acc_src = Account(
            account_id="acc-src-1",
            account_number="QA12SYNB0000000001",
            customer_id="cust-1",
            branch_id=branch_id,
            account_type="checking",
            currency="QAR",
            current_balance=Decimal("10000.0000"),
            available_balance=Decimal("10000.0000"),
        )
        session.add(acc_src)
        session.flush()

        ledger = LedgerService(session, treasury_clearing_account_id=clearing["QAR"])
        req = LedgerPostingRequest(
            idempotency_key="idem-test-001",
            source_account_id="acc-src-1",
            destination_account_id=clearing["QAR"],
            customer_id="cust-1",
            branch_id=branch_id,
            transaction_type="merchant_payment",
            channel="mobile_app",
            currency="QAR",
            amount=Decimal("250.5000"),
            fee_amount=Decimal("2.5000"),
        )
        tx1 = ledger.post_transaction(req)
        tx2 = ledger.post_transaction(req)  # Idempotent replay
        assert tx1.transaction_id == tx2.transaction_id

        entries = session.query(TransactionEntry).filter_by(transaction_id=tx1.transaction_id).all()
        assert len(entries) == 2
        debits = sum(e.amount for e in entries if e.entry_direction == "DEBIT")
        credits = sum(e.amount for e in entries if e.entry_direction == "CREDIT")
        assert debits == credits == Decimal("253.0000")

        session.refresh(acc_src)
        assert acc_src.current_balance == Decimal("9747.0000")


@pytest.mark.unit
def test_money_rejects_floats_and_unbalanced_entries(tmp_path: Path) -> None:
    with pytest.raises(LedgerInvariantError):
        quantize_money(12.34)  # type: ignore[arg-type]

    with pytest.raises(LedgerInvariantError):
        validate_balanced_entries([("DEBIT", Decimal("100.00")), ("CREDIT", Decimal("99.00"))])

    db_path = tmp_path / "rollback.sqlite"
    engine = build_engine(dsn=f"sqlite:///{db_path.as_posix()}")
    init_schema(engine)
    sf = make_session_factory(engine)
    with atomic_session(sf) as session:
        clearing = seed_reference_data(session)
        branch_id = session.query(Customer).first().home_branch_id
        session.add(
            Customer(
                customer_id="cust-low",
                customer_ref="CUST-LOW",
                full_name="Test Low",
                email="low@synthetic-bank.local",
                phone="+97450000002",
                national_id_masked="NID-****-0002",
                country="Qatar",
                city="Doha",
                segment="retail",
                home_branch_id=branch_id,
            )
        )
        session.add(
            Account(
                account_id="acc-low",
                account_number="QA12SYNB0000000002",
                customer_id="cust-low",
                branch_id=branch_id,
                account_type="checking",
                currency="QAR",
                current_balance=Decimal("50.0000"),
                available_balance=Decimal("50.0000"),
            )
        )

    with pytest.raises(LedgerInvariantError):
        with atomic_session(sf) as session:
            ledger = LedgerService(session, treasury_clearing_account_id=clearing["QAR"])
            ledger.post_transaction(
                LedgerPostingRequest(
                    idempotency_key="idem-fail-1",
                    source_account_id="acc-low",
                    destination_account_id=clearing["QAR"],
                    customer_id="cust-low",
                    branch_id=branch_id,
                    transaction_type="withdrawal",
                    channel="atm",
                    currency="QAR",
                    amount=Decimal("500.0000"),
                    event_time=datetime.now(UTC),
                )
            )
    with atomic_session(sf) as session:
        assert session.query(Transaction).count() == 0
