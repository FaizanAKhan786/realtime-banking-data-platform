"""Regression & deterministic expected-balance tests across analytical SQL, dbt, and Star Schema."""

from __future__ import annotations

from datetime import UTC, datetime
from decimal import Decimal
from pathlib import Path

import duckdb
import pytest

from analytics.query_runner import load_named_queries, run_all_queries


@pytest.mark.unit
def test_deterministic_known_balance_fixture_queries(tmp_path: Path) -> None:
    """Verify exact expected totals and balances against a tiny known hand-verified fixture."""
    duck_path = tmp_path / "known_fixture.duckdb"
    now = datetime(2026, 12, 10, 12, 0, tzinfo=UTC)

    with duckdb.connect(str(duck_path)) as conn:
        conn.execute(
            """
            CREATE TABLE branches (branch_id VARCHAR, branch_code VARCHAR, branch_name VARCHAR, country VARCHAR, city VARCHAR, region VARCHAR, swift_code VARCHAR, is_active BOOLEAN, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE customers (customer_id VARCHAR, customer_ref VARCHAR, full_name VARCHAR, email VARCHAR, phone VARCHAR, national_id_masked VARCHAR, country VARCHAR, city VARCHAR, segment VARCHAR, kyc_status VARCHAR, risk_tier VARCHAR, home_branch_id VARCHAR, is_active BOOLEAN, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE accounts (account_id VARCHAR, account_number VARCHAR, customer_id VARCHAR, branch_id VARCHAR, account_type VARCHAR, currency VARCHAR, current_balance DECIMAL(18,4), available_balance DECIMAL(18,4), daily_limit DECIMAL(18,4), status VARCHAR, opened_at TIMESTAMPTZ, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE merchants (merchant_id VARCHAR, merchant_code VARCHAR, merchant_name VARCHAR, mcc VARCHAR, category VARCHAR, country VARCHAR, city VARCHAR, settlement_currency VARCHAR, settlement_account_id VARCHAR, risk_score DECIMAL(5,2), is_active BOOLEAN, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE beneficiaries (beneficiary_id VARCHAR, customer_id VARCHAR, beneficiary_name VARCHAR, iban_or_account VARCHAR, bank_swift VARCHAR, country VARCHAR, currency VARCHAR, is_verified BOOLEAN, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE cards (card_id VARCHAR, account_id VARCHAR, customer_id VARCHAR, card_number_masked VARCHAR, card_number_hash VARCHAR, card_type VARCHAR, network VARCHAR, expiry_date DATE, status VARCHAR, contactless_enabled BOOLEAN, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE loans (loan_id VARCHAR, loan_number VARCHAR, customer_id VARCHAR, account_id VARCHAR, branch_id VARCHAR, loan_type VARCHAR, currency VARCHAR, principal_amount DECIMAL(18,4), outstanding_balance DECIMAL(18,4), interest_rate_bps INTEGER, term_months INTEGER, status VARCHAR, disbursed_at TIMESTAMPTZ, maturity_date DATE, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE loan_payments (loan_payment_id VARCHAR, loan_id VARCHAR, transaction_id VARCHAR, installment_number INTEGER, principal_paid DECIMAL(18,4), interest_paid DECIMAL(18,4), total_paid DECIMAL(18,4), currency VARCHAR, due_date DATE, paid_at TIMESTAMPTZ, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE exchange_rates (rate_id VARCHAR, base_currency VARCHAR, quote_currency VARCHAR, rate DECIMAL(18,8), effective_at TIMESTAMPTZ, source VARCHAR, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE transactions (transaction_id VARCHAR, idempotency_key VARCHAR, reference_number VARCHAR, source_account_id VARCHAR, destination_account_id VARCHAR, customer_id VARCHAR, branch_id VARCHAR, merchant_id VARCHAR, card_id VARCHAR, beneficiary_id VARCHAR, transaction_type VARCHAR, channel VARCHAR, currency VARCHAR, amount DECIMAL(18,4), fee_amount DECIMAL(18,4), usd_equivalent_amount DECIMAL(18,4), status VARCHAR, failure_reason VARCHAR, event_time TIMESTAMPTZ, settled_at TIMESTAMPTZ, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE transaction_entries (entry_id VARCHAR, transaction_id VARCHAR, account_id VARCHAR, entry_direction VARCHAR, amount DECIMAL(18,4), currency VARCHAR, balance_after DECIMAL(18,4), entry_sequence INTEGER, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            CREATE TABLE transaction_status_history (history_id VARCHAR, transaction_id VARCHAR, previous_status VARCHAR, new_status VARCHAR, reason VARCHAR, changed_by VARCHAR, changed_at TIMESTAMPTZ, created_at TIMESTAMPTZ, updated_at TIMESTAMPTZ);
            """
        )
        conn.execute(
            "INSERT INTO branches VALUES ('b1', 'QA-01', 'Doha HQ', 'Qatar', 'Doha', 'GCC', 'QNBAQAQA', TRUE, ?, ?)",
            [now, now],
        )
        conn.execute(
            "INSERT INTO customers VALUES ('c1', 'CUST-1', 'Fatima Al-Thani', 'f@ex.com', '+97450000001', '290****0001', 'Qatar', 'Doha', 'affluent', 'verified', 'low', 'b1', TRUE, ?, ?)",
            [now, now],
        )
        conn.execute(
            "INSERT INTO accounts VALUES ('a1', 'QA01SYNB0001', 'c1', 'b1', 'checking', 'USD', 1000.0000, 1000.0000, 50000.0000, 'active', ?, ?, ?)",
            [now, now, now],
        )
        conn.execute(
            "INSERT INTO accounts VALUES ('a2', 'QA01SYNB0002', 'c1', 'b1', 'treasury', 'USD', 5000.0000, 5000.0000, 50000.0000, 'active', ?, ?, ?)",
            [now, now, now],
        )
        conn.execute(
            "INSERT INTO merchants VALUES ('m1', 'MRC-1', 'Doha Tech', '5732', 'Electronics', 'Qatar', 'Doha', 'USD', 'a2', 10.00, TRUE, ?, ?)",
            [now, now],
        )
        # Known exact 2 transactions: $200.00 settled (fee $2.00) + $50.00 failed (fee $0.00)
        conn.execute(
            "INSERT INTO transactions VALUES ('t1', 'k1', 'REF1', 'a1', 'a2', 'c1', 'b1', 'm1', NULL, NULL, 'merchant_payment', 'mobile_app', 'USD', 200.0000, 2.0000, 200.0000, 'settled', NULL, ?, ?, ?, ?)",
            [now, now, now, now],
        )
        conn.execute(
            "INSERT INTO transactions VALUES ('t2', 'k2', 'REF2', 'a1', 'a2', 'c1', 'b1', 'm1', NULL, NULL, 'merchant_payment', 'mobile_app', 'USD', 50.0000, 0.0000, 50.0000, 'failed', 'INSUFFICIENT_FUNDS', ?, NULL, ?, ?)",
            [now, now, now],
        )
        conn.execute(
            "INSERT INTO transaction_entries VALUES ('e1', 't1', 'a1', 'DEBIT', 200.0000, 'USD', 800.0000, 1, ?, ?)",
            [now, now],
        )
        conn.execute(
            "INSERT INTO transaction_entries VALUES ('e2', 't1', 'a2', 'CREDIT', 200.0000, 'USD', 5200.0000, 2, ?, ?)",
            [now, now],
        )
        conn.execute(
            "INSERT INTO transaction_entries VALUES ('e3', 't2', 'a1', 'DEBIT', 50.0000, 'USD', 800.0000, 1, ?, ?)",
            [now, now],
        )
        conn.execute(
            "INSERT INTO transaction_entries VALUES ('e4', 't2', 'a2', 'CREDIT', 50.0000, 'USD', 5200.0000, 2, ?, ?)",
            [now, now],
        )
        conn.execute(
            "INSERT INTO transaction_status_history VALUES ('h1', 't1', 'pending', 'settled', 'OK', 'engine', ?, ?, ?)",
            [now, now, now],
        )

    queries = load_named_queries()
    assert len(queries) == 54
    results = run_all_queries(db_path=duck_path)
    assert len(results) == 54

    with duckdb.connect(str(duck_path)) as conn:
        imbalance_rows = conn.execute(queries["Q44_double_entry_imbalance_audit"]).fetchall()
        assert imbalance_rows == []
        dedup_row = conn.execute(queries["Q34_deduplicated_latest_idempotency_view"]).fetchone()
        assert dedup_row[0] == 2
        assert Decimal(str(dedup_row[1])) == Decimal("250.0000")
        recon = conn.execute(queries["Q54_reconciliation_hash_summary"]).fetchall()
        assert len(recon) == 2  # USD settled + USD failed
