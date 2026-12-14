-- =============================================================================
-- Amazon Redshift Materialized Views & Query Plan Verification
-- =============================================================================

CREATE MATERIALIZED VIEW analytics_dw.mv_daily_currency_summary
AUTO REFRESH YES AS
SELECT
    DATE_TRUNC('day', event_time) AS summary_date,
    currency,
    status,
    COUNT(*) AS tx_count,
    SUM(amount) AS total_native_amount,
    SUM(usd_equivalent_amount) AS total_usd_amount
FROM analytics_dw.fct_transactions
WHERE is_deleted = FALSE
GROUP BY 1, 2, 3;

CREATE MATERIALIZED VIEW analytics_dw.mv_channel_reliability
AUTO REFRESH YES AS
SELECT
    DATE_TRUNC('day', event_time) AS summary_date,
    channel,
    COUNT(*) AS tx_count,
    SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) AS settled_count,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_count,
    SUM(usd_equivalent_amount) AS total_usd_amount
FROM analytics_dw.fct_transactions
WHERE is_deleted = FALSE
GROUP BY 1, 2;

-- Example EXPLAIN plan check for partition/sortkey pruning:
-- EXPLAIN
-- SELECT currency, SUM(usd_equivalent_amount)
-- FROM analytics_dw.fct_transactions
-- WHERE event_time >= '2026-12-01' AND event_time < '2026-12-15'
-- GROUP BY currency;
