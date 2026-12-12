"""SQLAlchemy 2.0 ORM models for the 13-table normalized banking database."""

from __future__ import annotations

from datetime import UTC, date, datetime
from decimal import Decimal

from sqlalchemy import (
    Boolean,
    CheckConstraint,
    Date,
    DateTime,
    ForeignKey,
    Index,
    Integer,
    Numeric,
    String,
    Text,
    UniqueConstraint,
    text,
)
from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column, relationship


def utc_now() -> datetime:
    """Return timezone-aware UTC timestamp."""
    return datetime.now(UTC)


class Base(DeclarativeBase):
    """Base ORM class."""


class Branch(Base):
    __tablename__ = "branches"

    branch_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    branch_code: Mapped[str] = mapped_column(String(16), unique=True, nullable=False)
    branch_name: Mapped[str] = mapped_column(String(128), nullable=False)
    country: Mapped[str] = mapped_column(String(64), nullable=False)
    city: Mapped[str] = mapped_column(String(64), nullable=False)
    region: Mapped[str] = mapped_column(String(64), nullable=False)
    swift_code: Mapped[str] = mapped_column(String(11), nullable=False)
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        Index("idx_branches_country_city", "country", "city"),
        Index(
            "idx_branches_active",
            "branch_code",
            postgresql_where=text("is_active = TRUE"),
        ),
    )


class Customer(Base):
    __tablename__ = "customers"

    customer_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    customer_ref: Mapped[str] = mapped_column(String(32), unique=True, nullable=False)
    full_name: Mapped[str] = mapped_column(String(180), nullable=False)
    email: Mapped[str] = mapped_column(String(255), unique=True, nullable=False)
    phone: Mapped[str] = mapped_column(String(32), nullable=False)
    national_id_masked: Mapped[str] = mapped_column(String(32), nullable=False)
    country: Mapped[str] = mapped_column(String(64), nullable=False)
    city: Mapped[str] = mapped_column(String(64), nullable=False)
    segment: Mapped[str] = mapped_column(String(32), nullable=False)
    kyc_status: Mapped[str] = mapped_column(String(24), default="verified", nullable=False)
    risk_tier: Mapped[str] = mapped_column(String(16), default="low", nullable=False)
    home_branch_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("branches.branch_id"), nullable=False
    )
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    accounts: Mapped[list[Account]] = relationship(back_populates="customer")

    __table_args__ = (
        CheckConstraint(
            "segment IN ('retail', 'affluent', 'private_wealth', 'sme', 'corporate')",
            name="ck_customers_segment",
        ),
        CheckConstraint(
            "kyc_status IN ('pending', 'verified', 'enhanced_due_diligence', 'restricted')",
            name="ck_customers_kyc_status",
        ),
        CheckConstraint(
            "risk_tier IN ('low', 'medium', 'high')",
            name="ck_customers_risk_tier",
        ),
        Index("idx_customers_country_segment", "country", "segment"),
        Index("idx_customers_updated_at", "updated_at"),
    )


class Account(Base):
    __tablename__ = "accounts"

    account_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    account_number: Mapped[str] = mapped_column(String(34), unique=True, nullable=False)
    customer_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("customers.customer_id"), nullable=False
    )
    branch_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("branches.branch_id"), nullable=False
    )
    account_type: Mapped[str] = mapped_column(String(24), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    current_balance: Mapped[Decimal] = mapped_column(
        Numeric(18, 4), default=Decimal("0.0000"), nullable=False
    )
    available_balance: Mapped[Decimal] = mapped_column(
        Numeric(18, 4), default=Decimal("0.0000"), nullable=False
    )
    daily_limit: Mapped[Decimal] = mapped_column(
        Numeric(18, 4), default=Decimal("50000.0000"), nullable=False
    )
    status: Mapped[str] = mapped_column(String(24), default="active", nullable=False)
    opened_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    customer: Mapped[Customer] = relationship(back_populates="accounts")

    __table_args__ = (
        CheckConstraint(
            "account_type IN ('checking', 'savings', 'salary', 'treasury', 'settlement', 'merchant')",
            name="ck_accounts_type",
        ),
        CheckConstraint(
            "currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_accounts_currency",
        ),
        CheckConstraint(
            "status IN ('active', 'frozen', 'dormant', 'closed')",
            name="ck_accounts_status",
        ),
        CheckConstraint("current_balance >= 0", name="ck_accounts_non_negative_balance"),
        CheckConstraint("available_balance >= 0", name="ck_accounts_non_negative_avail"),
        Index("idx_accounts_customer_currency", "customer_id", "currency"),
        Index(
            "idx_accounts_active_status",
            "status",
            "currency",
            postgresql_where=text("status = 'active'"),
        ),
    )


class Merchant(Base):
    __tablename__ = "merchants"

    merchant_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    merchant_code: Mapped[str] = mapped_column(String(32), unique=True, nullable=False)
    merchant_name: Mapped[str] = mapped_column(String(180), nullable=False)
    mcc: Mapped[str] = mapped_column(String(4), nullable=False)
    category: Mapped[str] = mapped_column(String(64), nullable=False)
    country: Mapped[str] = mapped_column(String(64), nullable=False)
    city: Mapped[str] = mapped_column(String(64), nullable=False)
    settlement_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    settlement_account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.account_id"), nullable=False
    )
    risk_score: Mapped[Decimal] = mapped_column(
        Numeric(5, 2), default=Decimal("10.00"), nullable=False
    )
    is_active: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        CheckConstraint(
            "settlement_currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_merchants_currency",
        ),
        Index("idx_merchants_category_country", "category", "country"),
    )


class Beneficiary(Base):
    __tablename__ = "beneficiaries"

    beneficiary_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    customer_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("customers.customer_id"), nullable=False
    )
    beneficiary_name: Mapped[str] = mapped_column(String(180), nullable=False)
    iban_or_account: Mapped[str] = mapped_column(String(42), nullable=False)
    bank_swift: Mapped[str] = mapped_column(String(11), nullable=False)
    country: Mapped[str] = mapped_column(String(64), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    is_verified: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        UniqueConstraint("customer_id", "iban_or_account", name="uq_beneficiaries_cust_iban"),
        CheckConstraint(
            "currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_beneficiaries_currency",
        ),
        Index("idx_beneficiaries_customer", "customer_id"),
    )


class Card(Base):
    __tablename__ = "cards"

    card_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.account_id"), nullable=False
    )
    customer_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("customers.customer_id"), nullable=False
    )
    card_number_masked: Mapped[str] = mapped_column(String(24), nullable=False)
    card_number_hash: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    card_type: Mapped[str] = mapped_column(String(16), nullable=False)
    network: Mapped[str] = mapped_column(String(16), nullable=False)
    expiry_date: Mapped[date] = mapped_column(Date, nullable=False)
    status: Mapped[str] = mapped_column(String(16), default="active", nullable=False)
    contactless_enabled: Mapped[bool] = mapped_column(Boolean, default=True, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        CheckConstraint("card_type IN ('debit', 'credit', 'prepaid')", name="ck_cards_type"),
        CheckConstraint(
            "network IN ('visa', 'mastercard', 'amex', 'mada', 'naps')",
            name="ck_cards_network",
        ),
        CheckConstraint(
            "status IN ('active', 'blocked', 'expired', 'cancelled')",
            name="ck_cards_status",
        ),
        Index("idx_cards_account_status", "account_id", "status"),
    )


class ExchangeRate(Base):
    __tablename__ = "exchange_rates"

    rate_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    base_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    quote_currency: Mapped[str] = mapped_column(String(3), nullable=False)
    rate: Mapped[Decimal] = mapped_column(Numeric(18, 8), nullable=False)
    effective_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    source: Mapped[str] = mapped_column(String(48), default="central_bank_feed", nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        UniqueConstraint("base_currency", "quote_currency", "effective_at", name="uq_fx_pair_ts"),
        CheckConstraint("rate > 0", name="ck_fx_positive_rate"),
        CheckConstraint(
            "base_currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_fx_base_currency",
        ),
        CheckConstraint(
            "quote_currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_fx_quote_currency",
        ),
        Index("idx_fx_pair_effective", "base_currency", "quote_currency", "effective_at"),
    )


class Transaction(Base):
    __tablename__ = "transactions"

    transaction_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    idempotency_key: Mapped[str] = mapped_column(String(64), unique=True, nullable=False)
    reference_number: Mapped[str] = mapped_column(String(40), unique=True, nullable=False)
    source_account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.account_id"), nullable=False
    )
    destination_account_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("accounts.account_id"), nullable=True
    )
    customer_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("customers.customer_id"), nullable=False
    )
    branch_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("branches.branch_id"), nullable=False
    )
    merchant_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("merchants.merchant_id"), nullable=True
    )
    card_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("cards.card_id"), nullable=True
    )
    beneficiary_id: Mapped[str | None] = mapped_column(
        String(36), ForeignKey("beneficiaries.beneficiary_id"), nullable=True
    )
    transaction_type: Mapped[str] = mapped_column(String(32), nullable=False)
    channel: Mapped[str] = mapped_column(String(24), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    fee_amount: Mapped[Decimal] = mapped_column(
        Numeric(18, 4), default=Decimal("0.0000"), nullable=False
    )
    usd_equivalent_amount: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="pending", nullable=False)
    failure_reason: Mapped[str | None] = mapped_column(String(255), nullable=True)
    event_time: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    settled_at: Mapped[datetime | None] = mapped_column(DateTime(timezone=True), nullable=True)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    entries: Mapped[list[TransactionEntry]] = relationship(
        back_populates="transaction", cascade="all, delete-orphan"
    )

    __table_args__ = (
        CheckConstraint(
            "transaction_type IN ('deposit', 'withdrawal', 'internal_transfer', "
            "'merchant_payment', 'card_payment', 'international_transfer', 'refund', 'loan_repayment')",
            name="ck_tx_type",
        ),
        CheckConstraint(
            "channel IN ('mobile_app', 'web_portal', 'pos_terminal', 'atm', "
            "'wire_swift', 'api_gateway', 'branch_teller')",
            name="ck_tx_channel",
        ),
        CheckConstraint(
            "currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_tx_currency",
        ),
        CheckConstraint("amount > 0", name="ck_tx_positive_amount"),
        CheckConstraint("fee_amount >= 0", name="ck_tx_non_negative_fee"),
        CheckConstraint(
            "status IN ('pending', 'authorized', 'settled', 'failed', 'reversed', 'refunded')",
            name="ck_tx_status",
        ),
        Index("idx_tx_event_time_status", "event_time", "status"),
        Index("idx_tx_customer_event_time", "customer_id", "event_time"),
        Index("idx_tx_source_account_time", "source_account_id", "event_time"),
        Index("idx_tx_merchant_time", "merchant_id", "event_time"),
        Index(
            "idx_tx_inflight_partial",
            "status",
            "event_time",
            postgresql_where=text("status IN ('pending', 'authorized')"),
        ),
    )


class TransactionEntry(Base):
    __tablename__ = "transaction_entries"

    entry_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    transaction_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("transactions.transaction_id"), nullable=False
    )
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.account_id"), nullable=False
    )
    entry_direction: Mapped[str] = mapped_column(String(6), nullable=False)
    amount: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    balance_after: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    entry_sequence: Mapped[int] = mapped_column(Integer, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    transaction: Mapped[Transaction] = relationship(back_populates="entries")

    __table_args__ = (
        UniqueConstraint("transaction_id", "entry_sequence", name="uq_entry_tx_seq"),
        CheckConstraint("entry_direction IN ('DEBIT', 'CREDIT')", name="ck_entry_direction"),
        CheckConstraint("amount > 0", name="ck_entry_positive_amount"),
        CheckConstraint(
            "currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_entry_currency",
        ),
        Index("idx_entries_account_created", "account_id", "created_at"),
        Index("idx_entries_tx", "transaction_id"),
    )


class Loan(Base):
    __tablename__ = "loans"

    loan_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    loan_number: Mapped[str] = mapped_column(String(32), unique=True, nullable=False)
    customer_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("customers.customer_id"), nullable=False
    )
    account_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("accounts.account_id"), nullable=False
    )
    branch_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("branches.branch_id"), nullable=False
    )
    loan_type: Mapped[str] = mapped_column(String(24), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    principal_amount: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    outstanding_balance: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    interest_rate_bps: Mapped[int] = mapped_column(Integer, nullable=False)
    term_months: Mapped[int] = mapped_column(Integer, nullable=False)
    status: Mapped[str] = mapped_column(String(24), default="active", nullable=False)
    disbursed_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    maturity_date: Mapped[date] = mapped_column(Date, nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        CheckConstraint(
            "loan_type IN ('personal', 'mortgage', 'auto', 'sme_working_capital')",
            name="ck_loans_type",
        ),
        CheckConstraint(
            "currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')",
            name="ck_loans_currency",
        ),
        CheckConstraint("principal_amount > 0", name="ck_loans_principal"),
        CheckConstraint("outstanding_balance >= 0", name="ck_loans_outstanding"),
        CheckConstraint(
            "status IN ('active', 'paid_off', 'delinquent', 'defaulted')",
            name="ck_loans_status",
        ),
        Index("idx_loans_customer_status", "customer_id", "status"),
    )


class LoanPayment(Base):
    __tablename__ = "loan_payments"

    loan_payment_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    loan_id: Mapped[str] = mapped_column(String(36), ForeignKey("loans.loan_id"), nullable=False)
    transaction_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("transactions.transaction_id"), unique=True, nullable=False
    )
    installment_number: Mapped[int] = mapped_column(Integer, nullable=False)
    principal_paid: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    interest_paid: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    total_paid: Mapped[Decimal] = mapped_column(Numeric(18, 4), nullable=False)
    currency: Mapped[str] = mapped_column(String(3), nullable=False)
    due_date: Mapped[date] = mapped_column(Date, nullable=False)
    paid_at: Mapped[datetime] = mapped_column(DateTime(timezone=True), nullable=False)
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (
        UniqueConstraint("loan_id", "installment_number", name="uq_loan_installment"),
        CheckConstraint("principal_paid >= 0", name="ck_lp_principal"),
        CheckConstraint("interest_paid >= 0", name="ck_lp_interest"),
        CheckConstraint("total_paid > 0", name="ck_lp_total"),
        Index("idx_loan_payments_loan_due", "loan_id", "due_date"),
    )


class TransactionStatusHistory(Base):
    __tablename__ = "transaction_status_history"

    history_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    transaction_id: Mapped[str] = mapped_column(
        String(36), ForeignKey("transactions.transaction_id"), nullable=False
    )
    previous_status: Mapped[str | None] = mapped_column(String(24), nullable=True)
    new_status: Mapped[str] = mapped_column(String(24), nullable=False)
    reason: Mapped[str | None] = mapped_column(String(255), nullable=True)
    changed_by: Mapped[str] = mapped_column(String(64), default="ledger_engine", nullable=False)
    changed_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (Index("idx_tx_status_hist_tx_time", "transaction_id", "changed_at"),)


class AuditEvent(Base):
    __tablename__ = "audit_events"

    audit_id: Mapped[str] = mapped_column(String(36), primary_key=True)
    entity_type: Mapped[str] = mapped_column(String(48), nullable=False)
    entity_id: Mapped[str] = mapped_column(String(36), nullable=False)
    action: Mapped[str] = mapped_column(String(48), nullable=False)
    actor: Mapped[str] = mapped_column(String(64), nullable=False)
    payload_json: Mapped[str] = mapped_column(Text, default="{}", nullable=False)
    occurred_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    created_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, nullable=False
    )
    updated_at: Mapped[datetime] = mapped_column(
        DateTime(timezone=True), default=utc_now, onupdate=utc_now, nullable=False
    )

    __table_args__ = (Index("idx_audit_entity_time", "entity_type", "entity_id", "occurred_at"),)
