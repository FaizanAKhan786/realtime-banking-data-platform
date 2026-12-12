-- =============================================================================
-- 32 Production Analytical SQL Queries for Banking OLAP (DuckDB / PostgreSQL)
-- Each query is tagged with `-- name: QXX_<slug>` for automated runner & tests.
-- =============================================================================

-- name: Q01_daily_volume_running_total
WITH daily_curr AS (
    SELECT
        CAST(event_time AS DATE) AS tx_date,
        currency,
        COUNT(*) AS tx_count,
        SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS daily_usd
    FROM transactions
    WHERE status = 'settled'
    GROUP BY 1, 2
)
SELECT
    tx_date,
    currency,
    tx_count,
    daily_usd,
    SUM(daily_usd) OVER (PARTITION BY currency ORDER BY tx_date ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) AS running_usd_total
FROM daily_curr
ORDER BY tx_date DESC, daily_usd DESC;

-- name: Q02_rolling_7day_average_by_currency
WITH daily AS (
    SELECT CAST(event_time AS DATE) AS tx_date, currency, SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS usd_vol
    FROM transactions WHERE status = 'settled' GROUP BY 1, 2
)
SELECT
    tx_date,
    currency,
    usd_vol,
    ROUND(AVG(usd_vol) OVER (PARTITION BY currency ORDER BY tx_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS rolling_7d_avg_usd
FROM daily
ORDER BY currency, tx_date DESC;

-- name: Q03_mom_volume_growth
WITH monthly AS (
    SELECT DATE_TRUNC('month', CAST(event_time AS TIMESTAMP)) AS tx_month,
           SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
    FROM transactions WHERE status = 'settled' GROUP BY 1
)
SELECT
    tx_month,
    total_usd,
    LAG(total_usd) OVER (ORDER BY tx_month) AS prev_month_usd,
    ROUND((total_usd - LAG(total_usd) OVER (ORDER BY tx_month)) * 100.0 / NULLIF(LAG(total_usd) OVER (ORDER BY tx_month), 0), 2) AS mom_growth_pct
FROM monthly
ORDER BY tx_month;

-- name: Q04_dod_lead_lag_comparison
WITH daily AS (
    SELECT CAST(event_time AS DATE) AS tx_date, COUNT(*) AS tx_count, SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS usd_vol
    FROM transactions GROUP BY 1
)
SELECT
    tx_date,
    tx_count,
    LAG(tx_count, 1) OVER (ORDER BY tx_date) AS prev_day_tx,
    LEAD(tx_count, 1) OVER (ORDER BY tx_date) AS next_day_tx,
    tx_count - COALESCE(LAG(tx_count, 1) OVER (ORDER BY tx_date), 0) AS dod_delta
FROM daily
ORDER BY tx_date DESC;

-- name: Q05_customer_rfm_segmentation
WITH cust_stats AS (
    SELECT
        customer_id,
        MAX(CAST(event_time AS DATE)) AS last_tx_date,
        COUNT(*) AS frequency,
        SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS monetary_usd
    FROM transactions WHERE status = 'settled' GROUP BY customer_id
)
SELECT
    customer_id,
    last_tx_date,
    frequency,
    monetary_usd,
    NTILE(4) OVER (ORDER BY frequency) AS freq_quartile,
    NTILE(4) OVER (ORDER BY monetary_usd) AS monetary_quartile
FROM cust_stats
ORDER BY monetary_usd DESC
LIMIT 100;

-- name: Q06_customer_lifetime_value_ranking
SELECT
    c.customer_id,
    c.segment,
    c.country,
    COUNT(t.transaction_id) AS settled_tx_count,
    COALESCE(SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))), 0) AS clv_usd,
    DENSE_RANK() OVER (PARTITION BY c.segment ORDER BY COALESCE(SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))), 0) DESC) AS segment_rank
FROM customers c
LEFT JOIN transactions t ON c.customer_id = t.customer_id AND t.status = 'settled'
GROUP BY 1, 2, 3
ORDER BY clv_usd DESC
LIMIT 100;

-- name: Q07_customer_retention_cohort
WITH first_seen AS (
    SELECT customer_id, DATE_TRUNC('week', MIN(CAST(event_time AS TIMESTAMP))) AS cohort_week
    FROM transactions GROUP BY 1
),
activity AS (
    SELECT DISTINCT customer_id, DATE_TRUNC('week', CAST(event_time AS TIMESTAMP)) AS active_week
    FROM transactions
)
SELECT
    f.cohort_week,
    a.active_week,
    COUNT(DISTINCT a.customer_id) AS retained_customers
FROM first_seen f
JOIN activity a ON f.customer_id = a.customer_id
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: Q08_branch_performance_leaderboard
SELECT
    b.branch_code,
    b.branch_name,
    b.country,
    COUNT(t.transaction_id) AS tx_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd_volume,
    ROW_NUMBER() OVER (ORDER BY SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) DESC) AS volume_row_num,
    RANK() OVER (PARTITION BY b.country ORDER BY SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) DESC) AS country_rank
FROM branches b
JOIN transactions t ON b.branch_id = t.branch_id
WHERE t.status = 'settled'
GROUP BY 1, 2, 3
ORDER BY total_usd_volume DESC;

-- name: Q09_merchant_category_market_share
WITH cat_vol AS (
    SELECT m.category, COUNT(*) AS tx_count, SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS category_usd
    FROM transactions t
    JOIN merchants m ON t.merchant_id = m.merchant_id
    WHERE t.status = 'settled'
    GROUP BY 1
)
SELECT
    category,
    tx_count,
    category_usd,
    ROUND(category_usd * 100.0 / NULLIF(SUM(category_usd) OVER (), 0), 2) AS market_share_pct
FROM cat_vol
ORDER BY category_usd DESC;

-- name: Q10_top_merchants_per_country
WITH merch_totals AS (
    SELECT m.country, m.merchant_name, m.category,
           COUNT(*) AS tx_count,
           SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
    FROM transactions t
    JOIN merchants m ON t.merchant_id = m.merchant_id
    WHERE t.status = 'settled'
    GROUP BY 1, 2, 3
),
ranked AS (
    SELECT *, ROW_NUMBER() OVER (PARTITION BY country ORDER BY total_usd DESC) AS rn
    FROM merch_totals
)
SELECT country, rn, merchant_name, category, tx_count, total_usd
FROM ranked WHERE rn <= 5
ORDER BY country, rn;

-- name: Q11_payment_channel_success_failure_rates
SELECT
    channel,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) AS settled_tx,
    SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) AS failed_tx,
    ROUND(SUM(CASE WHEN status = 'settled' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS success_rate_pct,
    ROUND(SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS failure_rate_pct
FROM transactions
GROUP BY 1
ORDER BY total_tx DESC;

-- name: Q12_hourly_gcc_weekend_vs_weekday_traffic
SELECT
    EXTRACT(HOUR FROM CAST(event_time AS TIMESTAMP)) AS utc_hour,
    CASE WHEN EXTRACT(DOW FROM CAST(event_time AS TIMESTAMP)) IN (5, 6) THEN 'GCC_WEEKEND' ELSE 'GCC_WEEKDAY' END AS day_regime,
    COUNT(*) AS tx_count,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM transactions
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: Q13_high_velocity_burst_detection
WITH ordered_tx AS (
    SELECT
        customer_id,
        transaction_id,
        CAST(event_time AS TIMESTAMP) AS ev_ts,
        LAG(CAST(event_time AS TIMESTAMP)) OVER (PARTITION BY customer_id ORDER BY CAST(event_time AS TIMESTAMP)) AS prev_ts
    FROM transactions
)
SELECT
    customer_id,
    transaction_id,
    ev_ts,
    EXTRACT(EPOCH FROM (ev_ts - prev_ts)) AS seconds_since_prev
FROM ordered_tx
WHERE prev_ts IS NOT NULL AND EXTRACT(EPOCH FROM (ev_ts - prev_ts)) < 60
ORDER BY seconds_since_prev ASC
LIMIT 100;

-- name: Q14_double_entry_ledger_reconciliation
SELECT
    transaction_id,
    SUM(CASE WHEN entry_direction = 'DEBIT' THEN CAST(amount AS DECIMAL(18,4)) ELSE 0 END) AS total_debits,
    SUM(CASE WHEN entry_direction = 'CREDIT' THEN CAST(amount AS DECIMAL(18,4)) ELSE 0 END) AS total_credits,
    SUM(CASE WHEN entry_direction = 'DEBIT' THEN CAST(amount AS DECIMAL(18,4)) ELSE -CAST(amount AS DECIMAL(18,4)) END) AS net_imbalance
FROM transaction_entries
GROUP BY transaction_id
HAVING SUM(CASE WHEN entry_direction = 'DEBIT' THEN CAST(amount AS DECIMAL(18,4)) ELSE -CAST(amount AS DECIMAL(18,4)) END) <> 0;

-- name: Q15_account_activity_classification
SELECT
    a.account_type,
    a.currency,
    COUNT(DISTINCT a.account_id) AS total_accounts,
    COUNT(DISTINCT t.source_account_id) AS active_transacting_accounts
FROM accounts a
LEFT JOIN transactions t ON a.account_id = t.source_account_id
GROUP BY 1, 2
ORDER BY total_accounts DESC;

-- name: Q16_multi_currency_fx_exposure
SELECT
    currency,
    COUNT(*) AS tx_count,
    SUM(CAST(amount AS DECIMAL(18,4))) AS native_volume,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS usd_volume,
    ROUND(AVG(CAST(usd_equivalent_amount AS DECIMAL(18,4))), 2) AS avg_ticket_usd
FROM transactions
WHERE status = 'settled'
GROUP BY 1
ORDER BY usd_volume DESC;

-- name: Q17_international_transfer_corridors
SELECT
    b.country AS origin_country,
    t.currency,
    COUNT(*) AS transfer_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd,
    SUM(CAST(t.fee_amount AS DECIMAL(18,4))) AS total_fees
FROM transactions t
JOIN branches b ON t.branch_id = b.branch_id
WHERE t.transaction_type = 'international_transfer'
GROUP BY 1, 2
ORDER BY total_usd DESC;

-- name: Q18_loan_portfolio_summary
SELECT
    loan_type,
    currency,
    status,
    COUNT(*) AS loan_count,
    SUM(CAST(principal_amount AS DECIMAL(18,4))) AS total_principal,
    SUM(CAST(outstanding_balance AS DECIMAL(18,4))) AS total_outstanding
FROM loans
GROUP BY 1, 2, 3
ORDER BY total_principal DESC;

-- name: Q19_recursive_cte_daily_spine_gap_fill
WITH RECURSIVE date_bounds AS (
    SELECT MIN(CAST(event_time AS DATE)) AS min_d, MAX(CAST(event_time AS DATE)) AS max_d FROM transactions
),
date_spine AS (
    SELECT min_d AS cal_date FROM date_bounds
    UNION ALL
    SELECT cal_date + INTERVAL '1 day' FROM date_spine, date_bounds WHERE cal_date < max_d
),
daily_tx AS (
    SELECT CAST(event_time AS DATE) AS tx_date, COUNT(*) AS tx_count
    FROM transactions GROUP BY 1
)
SELECT CAST(s.cal_date AS DATE) AS calendar_date, COALESCE(d.tx_count, 0) AS tx_count
FROM date_spine s
LEFT JOIN daily_tx d ON CAST(s.cal_date AS DATE) = d.tx_date
ORDER BY calendar_date;

-- name: Q20_recursive_cte_hourly_spine
WITH RECURSIVE hours AS (
    SELECT 0 AS hr
    UNION ALL
    SELECT hr + 1 FROM hours WHERE hr < 23
)
SELECT
    h.hr AS hour_utc,
    COALESCE(COUNT(t.transaction_id), 0) AS tx_count
FROM hours h
LEFT JOIN transactions t ON EXTRACT(HOUR FROM CAST(t.event_time AS TIMESTAMP)) = h.hr
GROUP BY h.hr
ORDER BY h.hr;

-- name: Q21_card_network_settlement_funnel
SELECT
    ca.network,
    ca.card_type,
    COUNT(t.transaction_id) AS card_tx_count,
    SUM(CASE WHEN t.status = 'settled' THEN 1 ELSE 0 END) AS settled_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM cards ca
JOIN transactions t ON ca.card_id = t.card_id
GROUP BY 1, 2
ORDER BY card_tx_count DESC;

-- name: Q22_refund_reversal_rates_by_category
SELECT
    m.category,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN t.status IN ('refunded', 'reversed') THEN 1 ELSE 0 END) AS reversal_refund_count,
    ROUND(SUM(CASE WHEN t.status IN ('refunded', 'reversed') THEN 1 ELSE 0 END) * 100.0 / COUNT(*), 2) AS reversal_pct
FROM transactions t
JOIN merchants m ON t.merchant_id = m.merchant_id
GROUP BY 1
ORDER BY reversal_pct DESC;

-- name: Q23_salary_cycle_vs_midmonth_volume
SELECT
    CASE
        WHEN EXTRACT(DAY FROM CAST(event_time AS TIMESTAMP)) IN (25,26,27,28,29,30,31,1) THEN 'SALARY_CYCLE_WINDOW'
        ELSE 'MID_MONTH_BASELINE'
    END AS cycle_period,
    COUNT(*) AS tx_count,
    ROUND(AVG(CAST(usd_equivalent_amount AS DECIMAL(18,4))), 2) AS avg_usd,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM transactions
GROUP BY 1;

-- name: Q24_treasury_clearing_account_activity
SELECT
    a.account_number,
    a.currency,
    COUNT(e.entry_id) AS ledger_entry_count,
    SUM(CASE WHEN e.entry_direction = 'CREDIT' THEN CAST(e.amount AS DECIMAL(18,4)) ELSE 0 END) AS total_credits,
    SUM(CASE WHEN e.entry_direction = 'DEBIT' THEN CAST(e.amount AS DECIMAL(18,4)) ELSE 0 END) AS total_debits
FROM accounts a
JOIN transaction_entries e ON a.account_id = e.account_id
WHERE a.account_type = 'treasury'
GROUP BY 1, 2
ORDER BY a.currency;

-- name: Q25_risk_tier_transaction_concentration
SELECT
    c.risk_tier,
    c.kyc_status,
    COUNT(t.transaction_id) AS tx_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM customers c
JOIN transactions t ON c.customer_id = t.customer_id
GROUP BY 1, 2
ORDER BY total_usd DESC;

-- name: Q26_fee_revenue_breakdown
SELECT
    transaction_type,
    currency,
    COUNT(*) AS tx_count,
    SUM(CAST(fee_amount AS DECIMAL(18,4))) AS total_fee_native
FROM transactions
WHERE status = 'settled'
GROUP BY 1, 2
HAVING SUM(CAST(fee_amount AS DECIMAL(18,4))) > 0
ORDER BY total_fee_native DESC;

-- name: Q27_ticket_size_percentiles
SELECT
    transaction_id,
    currency,
    CAST(usd_equivalent_amount AS DECIMAL(18,4)) AS usd_amount,
    ROUND(PERCENT_RANK() OVER (PARTITION BY currency ORDER BY CAST(usd_equivalent_amount AS DECIMAL(18,4))), 4) AS pct_rank
FROM transactions
WHERE status = 'settled'
ORDER BY usd_amount DESC
LIMIT 50;

-- name: Q28_first_merchant_attribution
SELECT DISTINCT
    customer_id,
    FIRST_VALUE(merchant_id) OVER (PARTITION BY customer_id ORDER BY CAST(event_time AS TIMESTAMP)) AS first_merchant_id
FROM transactions
WHERE merchant_id IS NOT NULL
LIMIT 100;

-- name: Q29_transaction_type_mix
SELECT
    transaction_type,
    COUNT(*) AS tx_count,
    ROUND(COUNT(*) * 100.0 / SUM(COUNT(*)) OVER (), 2) AS share_pct,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM transactions
GROUP BY 1
ORDER BY tx_count DESC;

-- name: Q30_statistical_amount_outliers
WITH stats AS (
    SELECT AVG(CAST(usd_equivalent_amount AS DOUBLE)) AS mean_usd,
           STDDEV_POP(CAST(usd_equivalent_amount AS DOUBLE)) AS std_usd
    FROM transactions WHERE status = 'settled'
)
SELECT
    t.transaction_id,
    t.customer_id,
    t.currency,
    CAST(t.usd_equivalent_amount AS DECIMAL(18,4)) AS usd_amount,
    ROUND((CAST(t.usd_equivalent_amount AS DOUBLE) - s.mean_usd) / NULLIF(s.std_usd, 0), 2) AS z_score
FROM transactions t, stats s
WHERE t.status = 'settled'
  AND CAST(t.usd_equivalent_amount AS DOUBLE) > s.mean_usd + 3 * s.std_usd
ORDER BY z_score DESC
LIMIT 50;

-- name: Q31_failed_transaction_reasons
SELECT
    COALESCE(failure_reason, 'unspecified') AS failure_reason,
    channel,
    COUNT(*) AS failure_count,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS lost_usd_volume
FROM transactions
WHERE status = 'failed'
GROUP BY 1, 2
ORDER BY failure_count DESC;

-- name: Q32_source_to_ledger_completeness
SELECT
    (SELECT COUNT(*) FROM transactions) AS total_transactions,
    (SELECT COUNT(DISTINCT transaction_id) FROM transaction_entries) AS transactions_with_entries,
    (SELECT COUNT(*) FROM transactions) - (SELECT COUNT(DISTINCT transaction_id) FROM transaction_entries) AS missing_ledger_count;
