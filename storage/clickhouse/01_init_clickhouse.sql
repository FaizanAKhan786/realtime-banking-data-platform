-- =============================================================================
-- ClickHouse Analytical Data Warehouse DDL
-- Engines: ReplacingMergeTree (deduplication), SummingMergeTree & Materialized Views
-- =============================================================================

CREATE DATABASE IF NOT EXISTS banking_analytics;

-- 1. Dimension Tables (ReplacingMergeTree for idempotent SCD Type 1 updates)
CREATE TABLE IF NOT EXISTS banking_analytics.dim_customers (
    customer_id         String,
    customer_ref        String,
    country             LowCardinality(String),
    city                String,
    segment             LowCardinality(String),
    risk_tier           LowCardinality(String),
    kyc_status          LowCardinality(String),
    updated_at          DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (customer_id);

CREATE TABLE IF NOT EXISTS banking_analytics.dim_accounts (
    account_id          String,
    customer_id         String,
    branch_id           String,
    account_type        LowCardinality(String),
    currency            LowCardinality(String),
    status              LowCardinality(String),
    updated_at          DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (account_id);

CREATE TABLE IF NOT EXISTS banking_analytics.dim_merchants (
    merchant_id         String,
    merchant_code       String,
    merchant_name       String,
    mcc                 String,
    category            LowCardinality(String),
    country             LowCardinality(String),
    city                String,
    updated_at          DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (merchant_id);

CREATE TABLE IF NOT EXISTS banking_analytics.dim_branches (
    branch_id           String,
    branch_code         String,
    branch_name         String,
    country             LowCardinality(String),
    city                String,
    region              LowCardinality(String),
    updated_at          DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
ORDER BY (branch_id);

CREATE TABLE IF NOT EXISTS banking_analytics.dim_date (
    date_key            Date,
    year                UInt16,
    quarter             UInt8,
    month               UInt8,
    day_of_month        UInt8,
    day_of_week         UInt8,
    is_weekend_gcc      UInt8
) ENGINE = ReplacingMergeTree()
ORDER BY (date_key);

-- 2. Transaction Fact Table (ReplacingMergeTree handles at-least-once updates & duplicates)
CREATE TABLE IF NOT EXISTS banking_analytics.fact_transactions (
    transaction_id          String,
    idempotency_key         String,
    customer_id             String,
    source_account_id       String,
    destination_account_id  Nullable(String),
    branch_id               String,
    merchant_id             Nullable(String),
    transaction_type        LowCardinality(String),
    channel                 LowCardinality(String),
    currency                LowCardinality(String),
    amount                  Decimal(18, 4),
    fee_amount              Decimal(18, 4),
    usd_equivalent_amount   Decimal(18, 4),
    status                  LowCardinality(String),
    is_deleted              UInt8 DEFAULT 0,
    event_time              DateTime64(3, 'UTC'),
    updated_at              DateTime64(3, 'UTC')
) ENGINE = ReplacingMergeTree(updated_at)
PARTITION BY toYYYYMM(event_time)
ORDER BY (currency, event_time, transaction_id);

-- 3. Pre-Aggregated Tables & Materialized Views
CREATE TABLE IF NOT EXISTS banking_analytics.hourly_transaction_summary (
    hour_bucket             DateTime('UTC'),
    currency                LowCardinality(String),
    status                  LowCardinality(String),
    tx_count                UInt64,
    total_amount            Decimal(24, 4),
    total_usd_amount        Decimal(24, 4)
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(hour_bucket)
ORDER BY (hour_bucket, currency, status);

CREATE MATERIALIZED VIEW IF NOT EXISTS banking_analytics.mv_hourly_transaction_summary
TO banking_analytics.hourly_transaction_summary AS
SELECT
    toStartOfHour(event_time) AS hour_bucket,
    currency,
    status,
    count() AS tx_count,
    sum(amount) AS total_amount,
    sum(usd_equivalent_amount) AS total_usd_amount
FROM banking_analytics.fact_transactions
WHERE is_deleted = 0
GROUP BY hour_bucket, currency, status;

CREATE TABLE IF NOT EXISTS banking_analytics.daily_financial_summary (
    summary_date            Date,
    currency                LowCardinality(String),
    transaction_type        LowCardinality(String),
    tx_count                UInt64,
    total_amount            Decimal(24, 4),
    total_usd_amount        Decimal(24, 4),
    total_fees              Decimal(24, 4)
) ENGINE = SummingMergeTree()
PARTITION BY toYYYYMM(summary_date)
ORDER BY (summary_date, currency, transaction_type);

CREATE MATERIALIZED VIEW IF NOT EXISTS banking_analytics.mv_daily_financial_summary
TO banking_analytics.daily_financial_summary AS
SELECT
    toDate(event_time) AS summary_date,
    currency,
    transaction_type,
    count() AS tx_count,
    sum(amount) AS total_amount,
    sum(usd_equivalent_amount) AS total_usd_amount,
    sum(fee_amount) AS total_fees
FROM banking_analytics.fact_transactions
WHERE is_deleted = 0
GROUP BY summary_date, currency, transaction_type;

CREATE TABLE IF NOT EXISTS banking_analytics.merchant_performance (
    summary_date            Date,
    merchant_id             String,
    currency                LowCardinality(String),
    tx_count                UInt64,
    total_usd_amount        Decimal(24, 4)
) ENGINE = SummingMergeTree()
ORDER BY (summary_date, merchant_id, currency);

CREATE MATERIALIZED VIEW IF NOT EXISTS banking_analytics.mv_merchant_performance
TO banking_analytics.merchant_performance AS
SELECT
    toDate(event_time) AS summary_date,
    coalesce(merchant_id, 'NONE') AS merchant_id,
    currency,
    count() AS tx_count,
    sum(usd_equivalent_amount) AS total_usd_amount
FROM banking_analytics.fact_transactions
WHERE is_deleted = 0 AND merchant_id IS NOT NULL
GROUP BY summary_date, merchant_id, currency;

CREATE TABLE IF NOT EXISTS banking_analytics.payment_channel_analytics (
    summary_date            Date,
    channel                 LowCardinality(String),
    status                  LowCardinality(String),
    tx_count                UInt64,
    total_usd_amount        Decimal(24, 4)
) ENGINE = SummingMergeTree()
ORDER BY (summary_date, channel, status);

CREATE MATERIALIZED VIEW IF NOT EXISTS banking_analytics.mv_payment_channel_analytics
TO banking_analytics.payment_channel_analytics AS
SELECT
    toDate(event_time) AS summary_date,
    channel,
    status,
    count() AS tx_count,
    sum(usd_equivalent_amount) AS total_usd_amount
FROM banking_analytics.fact_transactions
WHERE is_deleted = 0
GROUP BY summary_date, channel, status;
