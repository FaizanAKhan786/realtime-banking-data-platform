-- =============================================================================
-- Composite, Partial, and BRIN Indexes for OLTP & Analytical Performance
-- =============================================================================

-- Branches
CREATE INDEX IF NOT EXISTS idx_branches_country_city ON branches (country, city);
CREATE INDEX IF NOT EXISTS idx_branches_active_code ON branches (branch_code) WHERE is_active = TRUE;

-- Customers
CREATE INDEX IF NOT EXISTS idx_customers_country_segment ON customers (country, segment);
CREATE INDEX IF NOT EXISTS idx_customers_updated_at ON customers (updated_at);
CREATE INDEX IF NOT EXISTS idx_customers_high_risk_partial ON customers (customer_id, kyc_status) WHERE risk_tier = 'high';

-- Accounts
CREATE INDEX IF NOT EXISTS idx_accounts_customer_currency ON accounts (customer_id, currency);
CREATE INDEX IF NOT EXISTS idx_accounts_active_partial ON accounts (status, currency) WHERE status = 'active';

-- Merchants
CREATE INDEX IF NOT EXISTS idx_merchants_category_country ON merchants (category, country);

-- Beneficiaries & Cards
CREATE INDEX IF NOT EXISTS idx_beneficiaries_customer ON beneficiaries (customer_id);
CREATE INDEX IF NOT EXISTS idx_cards_account_status ON cards (account_id, status);

-- Exchange Rates
CREATE INDEX IF NOT EXISTS idx_fx_pair_effective ON exchange_rates (base_currency, quote_currency, effective_at DESC);

-- Transactions (composite + partial + BRIN)
CREATE INDEX IF NOT EXISTS idx_tx_event_time_status ON transactions (event_time DESC, status);
CREATE INDEX IF NOT EXISTS idx_tx_customer_event_time ON transactions (customer_id, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_tx_source_account_time ON transactions (source_account_id, event_time DESC);
CREATE INDEX IF NOT EXISTS idx_tx_merchant_time ON transactions (merchant_id, event_time DESC) WHERE merchant_id IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_tx_inflight_partial ON transactions (status, event_time) WHERE status IN ('pending', 'authorized');
CREATE INDEX IF NOT EXISTS idx_tx_event_time_brin ON transactions USING BRIN (event_time);

-- Transaction Entries
CREATE INDEX IF NOT EXISTS idx_entries_account_created ON transaction_entries (account_id, created_at DESC);
CREATE INDEX IF NOT EXISTS idx_entries_tx ON transaction_entries (transaction_id);

-- Loans & Loan Payments
CREATE INDEX IF NOT EXISTS idx_loans_customer_status ON loans (customer_id, status);
CREATE INDEX IF NOT EXISTS idx_loan_payments_loan_due ON loan_payments (loan_id, due_date DESC);

-- History & Audit
CREATE INDEX IF NOT EXISTS idx_tx_status_hist_tx_time ON transaction_status_history (transaction_id, changed_at DESC);
CREATE INDEX IF NOT EXISTS idx_audit_entity_time ON audit_events (entity_type, entity_id, occurred_at DESC);
