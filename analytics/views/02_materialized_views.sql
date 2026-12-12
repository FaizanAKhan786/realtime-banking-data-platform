-- =============================================================================
-- Pre-Aggregated Analytical Views & Materialized Summary Definitions
-- =============================================================================

CREATE OR REPLACE VIEW vw_daily_currency_summary AS
SELECT
    CAST(event_time AS DATE) AS summary_date,
    currency,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) AS settled_tx,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_tx,
    SUM(CAST(amount AS DECIMAL(18,4))) AS total_native_amount,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd_amount
FROM transactions
GROUP BY 1, 2;

CREATE OR REPLACE VIEW vw_channel_performance AS
SELECT
    channel,
    COUNT(*) AS tx_count,
    SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) AS settled_count,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_count,
    ROUND(SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0), 2) AS success_rate_pct,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd_amount
FROM transactions
GROUP BY 1;

CREATE OR REPLACE VIEW vw_top_merchants AS
SELECT
    m.merchant_id,
    m.merchant_name,
    m.category,
    m.country,
    COUNT(t.transaction_id) AS tx_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd_volume
FROM merchants m
JOIN transactions t ON m.merchant_id = t.merchant_id
WHERE t.status = 'settled'
GROUP BY 1, 2, 3, 4;
