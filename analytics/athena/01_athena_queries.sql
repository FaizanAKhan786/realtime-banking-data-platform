-- =============================================================================
-- Amazon Athena Serverless SQL Queries over S3 Silver & Gold Partitions
-- Compares raw Silver Parquet/Delta scan vs pre-aggregated Gold partition scan.
-- =============================================================================

-- Q_ATHENA_01: Raw Silver scan (scans full transaction records for currency & date range)
SELECT
    event_date,
    currency,
    COUNT(*) AS tx_count,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18, 4))) AS total_usd_amount,
    ROUND(
        SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) * 100.0 / NULLIF(COUNT(*), 0),
        2
    ) AS success_rate_pct
FROM banking_lakehouse_dev.silver_transactions
WHERE is_deleted = FALSE
  AND event_date >= DATE '2026-12-01'
GROUP BY event_date, currency
ORDER BY event_date DESC, total_usd_amount DESC;

-- Q_ATHENA_02: Pre-aggregated Gold query (reduces bytes scanned by >95% on large datasets)
SELECT
    summary_date,
    currency,
    SUM(tx_count) AS tx_count,
    SUM(total_usd_amount) AS total_usd_amount,
    ROUND(SUM(settled_count) * 100.0 / NULLIF(SUM(tx_count), 0), 2) AS success_rate_pct
FROM banking_lakehouse_dev.gold_daily_ledger_balances
WHERE summary_date >= DATE '2026-12-01'
GROUP BY summary_date, currency
ORDER BY summary_date DESC, total_usd_amount DESC;

-- Q_ATHENA_03: Cross-border international remittance corridor analytics
SELECT
    summary_date,
    currency,
    remittance_count,
    remittance_usd_volume,
    remittance_fees
FROM banking_lakehouse_dev.gold_remittances
ORDER BY summary_date DESC, remittance_usd_volume DESC;

-- Q_ATHENA_04: Regional activity breakdown across GCC & Global banking corridors
SELECT
    branch_country,
    currency,
    SUM(tx_count) AS total_tx,
    SUM(total_usd_amount) AS total_usd_volume
FROM banking_lakehouse_dev.gold_regional_activity
GROUP BY branch_country, currency
ORDER BY total_usd_volume DESC;

-- Q_ATHENA_05: Ledger reconciliation exception audit from Glue job 6
SELECT
    transaction_id,
    net_imbalance
FROM banking_lakehouse_dev.gold_reconciliation_exceptions
ORDER BY ABS(net_imbalance) DESC;
