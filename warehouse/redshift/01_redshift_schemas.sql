-- =============================================================================
-- Amazon Redshift Serverless Schemas, Tables, Distribution & Sort Keys
-- =============================================================================

CREATE SCHEMA IF NOT EXISTS raw_staging;
CREATE SCHEMA IF NOT EXISTS analytics_dw;
CREATE SCHEMA IF NOT EXISTS governance;

-- Idempotent batch & manifest run tracking
CREATE TABLE IF NOT EXISTS governance.etl_run_history (
    run_id              VARCHAR(64) NOT NULL,
    batch_id            VARCHAR(64) NOT NULL PRIMARY KEY,
    target_table        VARCHAR(128) NOT NULL,
    manifest_uri        VARCHAR(512) NOT NULL,
    delta_version       BIGINT NOT NULL,
    expected_row_count  BIGINT NOT NULL,
    expected_usd_total  DECIMAL(24, 4) NOT NULL,
    status              VARCHAR(24) NOT NULL,
    started_at          TIMESTAMPTZ NOT NULL DEFAULT GETDATE(),
    completed_at        TIMESTAMPTZ
) DISTSTYLE ALL;

-- Staging table populated exclusively via COPY ... MANIFEST
CREATE TABLE IF NOT EXISTS raw_staging.stg_transactions_load (
    transaction_id          VARCHAR(36) NOT NULL,
    idempotency_key         VARCHAR(64) NOT NULL,
    reference_number        VARCHAR(40) NOT NULL,
    source_account_id       VARCHAR(36) NOT NULL,
    destination_account_id  VARCHAR(36),
    customer_id             VARCHAR(36) NOT NULL,
    branch_id               VARCHAR(36) NOT NULL,
    merchant_id             VARCHAR(36),
    transaction_type        VARCHAR(32) NOT NULL,
    channel                 VARCHAR(24) NOT NULL,
    currency                CHAR(3) NOT NULL,
    amount                  DECIMAL(18, 4) NOT NULL,
    fee_amount              DECIMAL(18, 4) NOT NULL,
    usd_equivalent_amount   DECIMAL(18, 4) NOT NULL,
    status                  VARCHAR(24) NOT NULL,
    event_time              TIMESTAMPTZ NOT NULL,
    updated_at              TIMESTAMPTZ NOT NULL,
    is_deleted              BOOLEAN NOT NULL DEFAULT FALSE,
    cdc_lsn                 BIGINT NOT NULL
) DISTSTYLE KEY DISTKEY (customer_id) SORTKEY (event_time, currency);

-- Small conformed dimensions use DISTSTYLE ALL for broadcast-free fact joins
CREATE TABLE IF NOT EXISTS analytics_dw.dim_branches (
    branch_sk   VARCHAR(32) NOT NULL PRIMARY KEY,
    branch_id   VARCHAR(36) NOT NULL,
    branch_code VARCHAR(16) NOT NULL,
    branch_name VARCHAR(128) NOT NULL,
    country     VARCHAR(64) NOT NULL,
    city        VARCHAR(64) NOT NULL,
    region      VARCHAR(64) NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
) DISTSTYLE ALL COMPOUND SORTKEY (country, branch_code);

CREATE TABLE IF NOT EXISTS analytics_dw.dim_merchants (
    merchant_sk VARCHAR(32) NOT NULL PRIMARY KEY,
    merchant_id VARCHAR(36) NOT NULL,
    merchant_code VARCHAR(32) NOT NULL,
    merchant_name VARCHAR(180) NOT NULL,
    mcc         CHAR(4) NOT NULL,
    category    VARCHAR(64) NOT NULL,
    country     VARCHAR(64) NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL
) DISTSTYLE ALL SORTKEY (category, merchant_id);

-- Large customer dimension co-located on customer_id with fct_transactions
CREATE TABLE IF NOT EXISTS analytics_dw.dim_customers_scd2 (
    customer_sk VARCHAR(32) NOT NULL PRIMARY KEY,
    customer_id VARCHAR(36) NOT NULL,
    customer_ref VARCHAR(32) NOT NULL,
    country     VARCHAR(64) NOT NULL,
    city        VARCHAR(64) NOT NULL,
    segment     VARCHAR(32) NOT NULL,
    kyc_status  VARCHAR(24) NOT NULL,
    risk_tier   VARCHAR(16) NOT NULL,
    valid_from  TIMESTAMPTZ NOT NULL,
    valid_to    TIMESTAMPTZ,
    is_current  BOOLEAN NOT NULL
) DISTSTYLE KEY DISTKEY (customer_id) SORTKEY (customer_id, valid_from);

-- Primary analytical fact table with AUTO encoding + DISTKEY(customer_id) + SORTKEY(event_time)
CREATE TABLE IF NOT EXISTS analytics_dw.fct_transactions (
    transaction_id          VARCHAR(36) NOT NULL PRIMARY KEY,
    customer_id             VARCHAR(36) NOT NULL,
    source_account_id       VARCHAR(36) NOT NULL,
    destination_account_id  VARCHAR(36),
    branch_id               VARCHAR(36) NOT NULL,
    merchant_id             VARCHAR(36),
    transaction_type        VARCHAR(32) NOT NULL ENCODE ZSTD,
    channel                 VARCHAR(24) NOT NULL ENCODE ZSTD,
    currency                CHAR(3) NOT NULL ENCODE ZSTD,
    amount                  DECIMAL(18, 4) NOT NULL ENCODE AZ64,
    fee_amount              DECIMAL(18, 4) NOT NULL ENCODE AZ64,
    usd_equivalent_amount   DECIMAL(18, 4) NOT NULL ENCODE AZ64,
    status                  VARCHAR(24) NOT NULL ENCODE ZSTD,
    event_time              TIMESTAMPTZ NOT NULL ENCODE AZ64,
    updated_at              TIMESTAMPTZ NOT NULL ENCODE AZ64,
    is_deleted              BOOLEAN NOT NULL DEFAULT FALSE,
    cdc_lsn                 BIGINT NOT NULL
) DISTSTYLE KEY DISTKEY (customer_id) COMPOUND SORTKEY (event_time, currency, status);
