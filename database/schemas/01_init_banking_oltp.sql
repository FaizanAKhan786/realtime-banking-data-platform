-- =============================================================================
-- Real-Time Banking Transaction Processing & CDC Platform
-- PostgreSQL 16 Operational Schema, Partitioning, Replication & Double-Entry DDL
-- =============================================================================

SET timezone = 'UTC';

-- -----------------------------------------------------------------------------
-- 1. Dedicated Logical Replication Role for Debezium CDC
-- -----------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_roles WHERE rolname = 'debezium_rep') THEN
        CREATE ROLE debezium_rep WITH LOGIN REPLICATION PASSWORD 'dev_replication_password';
    END IF;
END
$$;

GRANT USAGE ON SCHEMA public TO debezium_rep;

-- -----------------------------------------------------------------------------
-- 2. Trigger Function for UTC updated_at Maintenance
-- -----------------------------------------------------------------------------
CREATE OR REPLACE FUNCTION fn_set_updated_at()
RETURNS TRIGGER AS $$
BEGIN
    NEW.updated_at = (NOW() AT TIME ZONE 'UTC');
    RETURN NEW;
END;
$$ LANGUAGE plpgsql;

-- -----------------------------------------------------------------------------
-- 3. Core Reference & Customer Entities
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS branches (
    branch_id       VARCHAR(36) PRIMARY KEY,
    branch_code     VARCHAR(16) NOT NULL UNIQUE,
    branch_name     VARCHAR(128) NOT NULL,
    country         VARCHAR(64) NOT NULL,
    city            VARCHAR(64) NOT NULL,
    region          VARCHAR(64) NOT NULL,
    swift_code      VARCHAR(11) NOT NULL,
    is_active       BOOLEAN NOT NULL DEFAULT TRUE,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS customers (
    customer_id         VARCHAR(36) PRIMARY KEY,
    customer_ref        VARCHAR(32) NOT NULL UNIQUE,
    full_name           VARCHAR(180) NOT NULL,
    email               VARCHAR(255) NOT NULL UNIQUE,
    phone               VARCHAR(32) NOT NULL,
    national_id_masked  VARCHAR(32) NOT NULL,
    country             VARCHAR(64) NOT NULL,
    city                VARCHAR(64) NOT NULL,
    segment             VARCHAR(32) NOT NULL CHECK (segment IN ('retail', 'affluent', 'private_wealth', 'sme', 'corporate')),
    kyc_status          VARCHAR(24) NOT NULL DEFAULT 'verified' CHECK (kyc_status IN ('pending', 'verified', 'enhanced_due_diligence', 'restricted')),
    risk_tier           VARCHAR(16) NOT NULL DEFAULT 'low' CHECK (risk_tier IN ('low', 'medium', 'high')),
    home_branch_id      VARCHAR(36) NOT NULL REFERENCES branches(branch_id),
    is_active           BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS accounts (
    account_id          VARCHAR(36) PRIMARY KEY,
    account_number      VARCHAR(34) NOT NULL UNIQUE,
    customer_id         VARCHAR(36) NOT NULL REFERENCES customers(customer_id),
    branch_id           VARCHAR(36) NOT NULL REFERENCES branches(branch_id),
    account_type        VARCHAR(24) NOT NULL CHECK (account_type IN ('checking', 'savings', 'salary', 'treasury', 'settlement', 'merchant')),
    currency            CHAR(3) NOT NULL CHECK (currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    current_balance     NUMERIC(18, 4) NOT NULL DEFAULT 0.0000 CHECK (current_balance >= 0),
    available_balance   NUMERIC(18, 4) NOT NULL DEFAULT 0.0000 CHECK (available_balance >= 0),
    daily_limit         NUMERIC(18, 4) NOT NULL DEFAULT 50000.0000 CHECK (daily_limit > 0),
    status              VARCHAR(24) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'frozen', 'dormant', 'closed')),
    opened_at           TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS merchants (
    merchant_id             VARCHAR(36) PRIMARY KEY,
    merchant_code           VARCHAR(32) NOT NULL UNIQUE,
    merchant_name           VARCHAR(180) NOT NULL,
    mcc                     CHAR(4) NOT NULL,
    category                VARCHAR(64) NOT NULL,
    country                 VARCHAR(64) NOT NULL,
    city                    VARCHAR(64) NOT NULL,
    settlement_currency     CHAR(3) NOT NULL CHECK (settlement_currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    settlement_account_id   VARCHAR(36) NOT NULL REFERENCES accounts(account_id),
    risk_score              NUMERIC(5, 2) NOT NULL DEFAULT 10.00 CHECK (risk_score BETWEEN 0 AND 100),
    is_active               BOOLEAN NOT NULL DEFAULT TRUE,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS beneficiaries (
    beneficiary_id      VARCHAR(36) PRIMARY KEY,
    customer_id         VARCHAR(36) NOT NULL REFERENCES customers(customer_id),
    beneficiary_name    VARCHAR(180) NOT NULL,
    iban_or_account     VARCHAR(42) NOT NULL,
    bank_swift          VARCHAR(11) NOT NULL,
    country             VARCHAR(64) NOT NULL,
    currency            CHAR(3) NOT NULL CHECK (currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    is_verified         BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_beneficiaries_cust_iban UNIQUE (customer_id, iban_or_account)
);

CREATE TABLE IF NOT EXISTS cards (
    card_id             VARCHAR(36) PRIMARY KEY,
    account_id          VARCHAR(36) NOT NULL REFERENCES accounts(account_id),
    customer_id         VARCHAR(36) NOT NULL REFERENCES customers(customer_id),
    card_number_masked  VARCHAR(24) NOT NULL,
    card_number_hash    VARCHAR(64) NOT NULL UNIQUE,
    card_type           VARCHAR(16) NOT NULL CHECK (card_type IN ('debit', 'credit', 'prepaid')),
    network             VARCHAR(16) NOT NULL CHECK (network IN ('visa', 'mastercard', 'amex', 'mada', 'naps')),
    expiry_date         DATE NOT NULL,
    status              VARCHAR(16) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'blocked', 'expired', 'cancelled')),
    contactless_enabled BOOLEAN NOT NULL DEFAULT TRUE,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS exchange_rates (
    rate_id         VARCHAR(36) PRIMARY KEY,
    base_currency   CHAR(3) NOT NULL CHECK (base_currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    quote_currency  CHAR(3) NOT NULL CHECK (quote_currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    rate            NUMERIC(18, 8) NOT NULL CHECK (rate > 0),
    effective_at    TIMESTAMPTZ NOT NULL,
    source          VARCHAR(48) NOT NULL DEFAULT 'central_bank_feed',
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_fx_pair_ts UNIQUE (base_currency, quote_currency, effective_at)
);

-- -----------------------------------------------------------------------------
-- 4. Partitioned Transaction Fact Table & Double-Entry Ledger
-- -----------------------------------------------------------------------------
CREATE TABLE IF NOT EXISTS transactions (
    transaction_id          VARCHAR(36) NOT NULL,
    idempotency_key         VARCHAR(64) NOT NULL,
    reference_number        VARCHAR(40) NOT NULL,
    source_account_id       VARCHAR(36) NOT NULL REFERENCES accounts(account_id),
    destination_account_id  VARCHAR(36) REFERENCES accounts(account_id),
    customer_id             VARCHAR(36) NOT NULL REFERENCES customers(customer_id),
    branch_id               VARCHAR(36) NOT NULL REFERENCES branches(branch_id),
    merchant_id             VARCHAR(36) REFERENCES merchants(merchant_id),
    card_id                 VARCHAR(36) REFERENCES cards(card_id),
    beneficiary_id          VARCHAR(36) REFERENCES beneficiaries(beneficiary_id),
    transaction_type        VARCHAR(32) NOT NULL CHECK (transaction_type IN (
        'deposit', 'withdrawal', 'internal_transfer', 'merchant_payment',
        'card_payment', 'international_transfer', 'refund', 'loan_repayment'
    )),
    channel                 VARCHAR(24) NOT NULL CHECK (channel IN (
        'mobile_app', 'web_portal', 'pos_terminal', 'atm',
        'wire_swift', 'api_gateway', 'branch_teller'
    )),
    currency                CHAR(3) NOT NULL CHECK (currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    amount                  NUMERIC(18, 4) NOT NULL CHECK (amount > 0),
    fee_amount              NUMERIC(18, 4) NOT NULL DEFAULT 0.0000 CHECK (fee_amount >= 0),
    usd_equivalent_amount   NUMERIC(18, 4) NOT NULL CHECK (usd_equivalent_amount > 0),
    status                  VARCHAR(24) NOT NULL DEFAULT 'pending' CHECK (status IN (
        'pending', 'authorized', 'settled', 'failed', 'reversed', 'refunded'
    )),
    failure_reason          VARCHAR(255),
    event_time              TIMESTAMPTZ NOT NULL,
    settled_at              TIMESTAMPTZ,
    created_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at              TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (transaction_id, event_time),
    CONSTRAINT uq_tx_idempotency_event UNIQUE (idempotency_key, event_time),
    CONSTRAINT uq_tx_ref_event UNIQUE (reference_number, event_time)
) PARTITION BY RANGE (event_time);

CREATE TABLE IF NOT EXISTS transactions_2026_11 PARTITION OF transactions
    FOR VALUES FROM ('2026-11-01 00:00:00+00') TO ('2026-12-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS transactions_2026_12 PARTITION OF transactions
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS transactions_2027_01 PARTITION OF transactions
    FOR VALUES FROM ('2027-01-01 00:00:00+00') TO ('2027-02-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS transactions_default PARTITION OF transactions DEFAULT;

CREATE TABLE IF NOT EXISTS transaction_entries (
    entry_id        VARCHAR(36) PRIMARY KEY,
    transaction_id  VARCHAR(36) NOT NULL,
    account_id      VARCHAR(36) NOT NULL REFERENCES accounts(account_id),
    entry_direction VARCHAR(6) NOT NULL CHECK (entry_direction IN ('DEBIT', 'CREDIT')),
    amount          NUMERIC(18, 4) NOT NULL CHECK (amount > 0),
    currency        CHAR(3) NOT NULL CHECK (currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    balance_after   NUMERIC(18, 4) NOT NULL,
    entry_sequence  INTEGER NOT NULL,
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_entry_tx_seq UNIQUE (transaction_id, entry_sequence)
);

CREATE TABLE IF NOT EXISTS loans (
    loan_id             VARCHAR(36) PRIMARY KEY,
    loan_number         VARCHAR(32) NOT NULL UNIQUE,
    customer_id         VARCHAR(36) NOT NULL REFERENCES customers(customer_id),
    account_id          VARCHAR(36) NOT NULL REFERENCES accounts(account_id),
    branch_id           VARCHAR(36) NOT NULL REFERENCES branches(branch_id),
    loan_type           VARCHAR(24) NOT NULL CHECK (loan_type IN ('personal', 'mortgage', 'auto', 'sme_working_capital')),
    currency            CHAR(3) NOT NULL CHECK (currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    principal_amount    NUMERIC(18, 4) NOT NULL CHECK (principal_amount > 0),
    outstanding_balance NUMERIC(18, 4) NOT NULL CHECK (outstanding_balance >= 0),
    interest_rate_bps   INTEGER NOT NULL CHECK (interest_rate_bps >= 0),
    term_months         INTEGER NOT NULL CHECK (term_months > 0),
    status              VARCHAR(24) NOT NULL DEFAULT 'active' CHECK (status IN ('active', 'paid_off', 'delinquent', 'defaulted')),
    disbursed_at        TIMESTAMPTZ NOT NULL,
    maturity_date       DATE NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS loan_payments (
    loan_payment_id     VARCHAR(36) PRIMARY KEY,
    loan_id             VARCHAR(36) NOT NULL REFERENCES loans(loan_id),
    transaction_id      VARCHAR(36) NOT NULL UNIQUE,
    installment_number  INTEGER NOT NULL CHECK (installment_number > 0),
    principal_paid      NUMERIC(18, 4) NOT NULL CHECK (principal_paid >= 0),
    interest_paid       NUMERIC(18, 4) NOT NULL CHECK (interest_paid >= 0),
    total_paid          NUMERIC(18, 4) NOT NULL CHECK (total_paid > 0),
    currency            CHAR(3) NOT NULL CHECK (currency IN ('QAR', 'AED', 'SAR', 'INR', 'USD', 'EUR', 'GBP')),
    due_date            DATE NOT NULL,
    paid_at             TIMESTAMPTZ NOT NULL,
    created_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at          TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    CONSTRAINT uq_loan_installment UNIQUE (loan_id, installment_number)
);

CREATE TABLE IF NOT EXISTS transaction_status_history (
    history_id      VARCHAR(36) PRIMARY KEY,
    transaction_id  VARCHAR(36) NOT NULL,
    previous_status VARCHAR(24),
    new_status      VARCHAR(24) NOT NULL,
    reason          VARCHAR(255),
    changed_by      VARCHAR(64) NOT NULL DEFAULT 'ledger_engine',
    changed_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at      TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at      TIMESTAMPTZ NOT NULL DEFAULT NOW()
);

CREATE TABLE IF NOT EXISTS audit_events (
    audit_id    VARCHAR(36) NOT NULL,
    entity_type VARCHAR(48) NOT NULL,
    entity_id   VARCHAR(36) NOT NULL,
    action      VARCHAR(48) NOT NULL,
    actor       VARCHAR(64) NOT NULL,
    payload_json JSONB NOT NULL DEFAULT '{}'::jsonb,
    occurred_at TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    created_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT NOW(),
    PRIMARY KEY (audit_id, occurred_at)
) PARTITION BY RANGE (occurred_at);

CREATE TABLE IF NOT EXISTS audit_events_2026_12 PARTITION OF audit_events
    FOR VALUES FROM ('2026-12-01 00:00:00+00') TO ('2027-01-01 00:00:00+00');
CREATE TABLE IF NOT EXISTS audit_events_default PARTITION OF audit_events DEFAULT;

-- -----------------------------------------------------------------------------
-- 5. REPLICA IDENTITY FULL for Complete Before/After Debezium CDC Payloads
-- -----------------------------------------------------------------------------
ALTER TABLE branches REPLICA IDENTITY FULL;
ALTER TABLE customers REPLICA IDENTITY FULL;
ALTER TABLE accounts REPLICA IDENTITY FULL;
ALTER TABLE merchants REPLICA IDENTITY FULL;
ALTER TABLE beneficiaries REPLICA IDENTITY FULL;
ALTER TABLE cards REPLICA IDENTITY FULL;
ALTER TABLE exchange_rates REPLICA IDENTITY FULL;
ALTER TABLE transactions REPLICA IDENTITY FULL;
ALTER TABLE transaction_entries REPLICA IDENTITY FULL;
ALTER TABLE loans REPLICA IDENTITY FULL;
ALTER TABLE loan_payments REPLICA IDENTITY FULL;
ALTER TABLE transaction_status_history REPLICA IDENTITY FULL;
ALTER TABLE audit_events REPLICA IDENTITY FULL;

-- -----------------------------------------------------------------------------
-- 6. Publication for Debezium pgoutput Logical Replication
-- -----------------------------------------------------------------------------
DO $$
BEGIN
    IF NOT EXISTS (SELECT 1 FROM pg_publication WHERE pubname = 'banking_cdc_pub') THEN
        CREATE PUBLICATION banking_cdc_pub FOR TABLE
            branches,
            customers,
            accounts,
            merchants,
            beneficiaries,
            cards,
            exchange_rates,
            transactions,
            transaction_entries,
            loans,
            loan_payments,
            transaction_status_history,
            audit_events
        WITH (publish_via_partition_root = true);
    END IF;
END
$$;

GRANT SELECT ON ALL TABLES IN SCHEMA public TO debezium_rep;
ALTER DEFAULT PRIVILEGES IN SCHEMA public GRANT SELECT ON TABLES TO debezium_rep;
