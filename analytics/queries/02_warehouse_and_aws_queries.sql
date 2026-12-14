-- Extended Enterprise Warehouse, Reconciliation, Retention, Latency & Risk Queries (Q33-Q54)

-- name: Q33_incremental_watermark_window_load
WITH watermark AS (
    SELECT COALESCE(MAX(CAST(updated_at AS TIMESTAMP)), TIMESTAMP '2026-01-01 00:00:00') - INTERVAL '7 days' AS cutoff_ts
    FROM transactions
)
SELECT
    t.transaction_id,
    t.currency,
    CAST(t.usd_equivalent_amount AS DECIMAL(18,4)) AS usd_equivalent_amount,
    t.updated_at
FROM transactions t, watermark w
WHERE CAST(t.updated_at AS TIMESTAMP) >= w.cutoff_ts
ORDER BY t.updated_at DESC
LIMIT 200;

-- name: Q34_deduplicated_latest_idempotency_view
WITH ranked AS (
    SELECT
        transaction_id,
        idempotency_key,
        status,
        CAST(usd_equivalent_amount AS DECIMAL(18,4)) AS usd_equivalent_amount,
        updated_at,
        ROW_NUMBER() OVER (PARTITION BY idempotency_key ORDER BY CAST(updated_at AS TIMESTAMP) DESC) AS rn
    FROM transactions
)
SELECT COUNT(*) AS deduplicated_rows, SUM(usd_equivalent_amount) AS total_usd
FROM ranked
WHERE rn = 1;

-- name: Q35_customer_cohort_month_retention
WITH first_tx AS (
    SELECT
        customer_id,
        DATE_TRUNC('month', MIN(CAST(event_time AS TIMESTAMP))) AS cohort_month
    FROM transactions
    GROUP BY customer_id
),
activity AS (
    SELECT DISTINCT
        t.customer_id,
        f.cohort_month,
        DATE_TRUNC('month', CAST(t.event_time AS TIMESTAMP)) AS activity_month
    FROM transactions t
    JOIN first_tx f ON t.customer_id = f.customer_id
)
SELECT
    CAST(cohort_month AS DATE) AS cohort_month,
    CAST(activity_month AS DATE) AS activity_month,
    COUNT(DISTINCT customer_id) AS active_customers
FROM activity
GROUP BY 1, 2
ORDER BY 1, 2;

-- name: Q36_rolling_30d_customer_velocity
WITH daily_cust AS (
    SELECT
        customer_id,
        CAST(event_time AS DATE) AS tx_date,
        COUNT(*) AS tx_cnt,
        SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS daily_usd
    FROM transactions
    WHERE status = 'settled'
    GROUP BY 1, 2
)
SELECT
    customer_id,
    tx_date,
    daily_usd,
    SUM(daily_usd) OVER (
        PARTITION BY customer_id
        ORDER BY tx_date
        RANGE BETWEEN INTERVAL '30 days' PRECEDING AND CURRENT ROW
    ) AS rolling_30d_usd
FROM daily_cust
ORDER BY rolling_30d_usd DESC
LIMIT 100;

-- name: Q37_branch_deposit_to_loan_ratio
WITH deposits AS (
    SELECT
        branch_id,
        SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS deposit_usd
    FROM transactions
    WHERE transaction_type = 'deposit' AND status = 'settled'
    GROUP BY branch_id
),
loans_agg AS (
    SELECT
        branch_id,
        SUM(CAST(principal_amount AS DECIMAL(18,4))) AS total_principal,
        SUM(CAST(outstanding_balance AS DECIMAL(18,4))) AS total_outstanding
    FROM loans
    GROUP BY branch_id
)
SELECT
    b.branch_code,
    b.country,
    COALESCE(d.deposit_usd, 0) AS deposit_usd,
    COALESCE(l.total_principal, 0) AS loan_principal,
    ROUND(COALESCE(l.total_principal, 0) / NULLIF(COALESCE(d.deposit_usd, 0), 0), 4) AS loan_to_deposit_ratio
FROM branches b
LEFT JOIN deposits d ON b.branch_id = d.branch_id
LEFT JOIN loans_agg l ON b.branch_id = l.branch_id
ORDER BY deposit_usd DESC;

-- name: Q38_card_network_decline_analysis
SELECT
    c.network,
    c.card_type,
    c.contactless_enabled,
    COUNT(t.transaction_id) AS tx_count,
    SUM(CASE WHEN t.status = 'failed' THEN 1 ELSE 0 END) AS failed_count,
    ROUND(100.0 * SUM(CASE WHEN t.status = 'failed' THEN 1 ELSE 0 END) / NULLIF(COUNT(t.transaction_id), 0), 2) AS decline_rate_pct
FROM cards c
JOIN transactions t ON c.card_id = t.card_id
GROUP BY 1, 2, 3
ORDER BY tx_count DESC;

-- name: Q39_fx_cross_currency_remittance_corridors
SELECT
    a.currency AS source_account_currency,
    t.currency AS payment_currency,
    COUNT(*) AS transfer_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd_volume,
    SUM(CAST(t.fee_amount AS DECIMAL(18,4))) AS total_fees
FROM transactions t
JOIN accounts a ON t.source_account_id = a.account_id
WHERE t.transaction_type IN ('international_transfer', 'internal_transfer')
GROUP BY 1, 2
ORDER BY total_usd_volume DESC;

-- name: Q40_beneficiary_concentration_risk
SELECT
    b.country AS beneficiary_country,
    b.is_verified,
    COUNT(t.transaction_id) AS transfer_count,
    COUNT(DISTINCT t.customer_id) AS unique_senders,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM transactions t
JOIN beneficiaries b ON t.beneficiary_id = b.beneficiary_id
GROUP BY 1, 2
ORDER BY total_usd DESC;

-- name: Q41_merchant_chargeback_refund_rate
SELECT
    m.category,
    COUNT(*) AS total_tx,
    SUM(CASE WHEN t.status IN ('refunded', 'reversed') OR t.transaction_type = 'refund' THEN 1 ELSE 0 END) AS refund_or_reversal_cnt,
    ROUND(
        100.0 * SUM(CASE WHEN t.status IN ('refunded', 'reversed') OR t.transaction_type = 'refund' THEN 1 ELSE 0 END)
        / NULLIF(COUNT(*), 0),
        2
    ) AS refund_rate_pct
FROM transactions t
JOIN merchants m ON t.merchant_id = m.merchant_id
GROUP BY 1
ORDER BY refund_rate_pct DESC;

-- name: Q42_hourly_peak_gcc_business_hours
SELECT
    EXTRACT(HOUR FROM CAST(event_time AS TIMESTAMP)) AS hour_utc,
    CASE
        WHEN EXTRACT(HOUR FROM CAST(event_time AS TIMESTAMP)) BETWEEN 5 AND 14 THEN 'GCC_Business_Hours'
        ELSE 'Off_Peak_Hours'
    END AS window_label,
    COUNT(*) AS tx_count,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd
FROM transactions
GROUP BY 1, 2
ORDER BY hour_utc;

-- name: Q43_account_dormancy_and_zero_activity
SELECT
    a.account_type,
    a.currency,
    COUNT(a.account_id) AS total_accounts,
    SUM(CASE WHEN t.source_account_id IS NULL THEN 1 ELSE 0 END) AS dormant_accounts_no_tx
FROM accounts a
LEFT JOIN (SELECT DISTINCT source_account_id FROM transactions) t
  ON a.account_id = t.source_account_id
GROUP BY 1, 2
ORDER BY total_accounts DESC;

-- name: Q44_double_entry_imbalance_audit
SELECT
    e.transaction_id,
    SUM(CASE WHEN e.entry_direction = 'DEBIT' THEN CAST(e.amount AS DECIMAL(18,4)) ELSE 0 END) AS debits,
    SUM(CASE WHEN e.entry_direction = 'CREDIT' THEN CAST(e.amount AS DECIMAL(18,4)) ELSE 0 END) AS credits,
    SUM(CASE WHEN e.entry_direction = 'DEBIT' THEN CAST(e.amount AS DECIMAL(18,4)) ELSE -CAST(e.amount AS DECIMAL(18,4)) END) AS net_diff
FROM transaction_entries e
GROUP BY e.transaction_id
HAVING ABS(SUM(CASE WHEN e.entry_direction = 'DEBIT' THEN CAST(e.amount AS DECIMAL(18,4)) ELSE -CAST(e.amount AS DECIMAL(18,4)) END)) > 0.0001;

-- name: Q45_loan_principal_interest_amortization
SELECT
    l.loan_type,
    COUNT(lp.loan_payment_id) AS payment_count,
    SUM(CAST(lp.principal_paid AS DECIMAL(18,4))) AS principal_collected,
    SUM(CAST(lp.interest_paid AS DECIMAL(18,4))) AS interest_collected,
    SUM(CASE WHEN CAST(lp.paid_at AS DATE) > CAST(lp.due_date AS DATE) THEN 1 ELSE 0 END) AS late_installments
FROM loan_payments lp
JOIN loans l ON lp.loan_id = l.loan_id
GROUP BY 1
ORDER BY principal_collected DESC;

-- name: Q46_fee_revenue_yield_by_channel_currency
SELECT
    channel,
    currency,
    COUNT(*) AS tx_count,
    SUM(CAST(amount AS DECIMAL(18,4))) AS gross_native_amount,
    SUM(CAST(fee_amount AS DECIMAL(18,4))) AS total_native_fee,
    ROUND(10000.0 * SUM(CAST(fee_amount AS DECIMAL(18,4))) / NULLIF(SUM(CAST(amount AS DECIMAL(18,4))), 0), 2) AS fee_bps
FROM transactions
WHERE status = 'settled'
GROUP BY 1, 2
ORDER BY fee_bps DESC;

-- name: Q47_top_decile_wealth_concentration_ntile
WITH cust_spend AS (
    SELECT
        customer_id,
        SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS spend_usd
    FROM transactions
    WHERE status = 'settled'
    GROUP BY 1
),
deciles AS (
    SELECT
        customer_id,
        spend_usd,
        NTILE(10) OVER (ORDER BY spend_usd DESC) AS spend_decile
    FROM cust_spend
)
SELECT
    spend_decile,
    COUNT(*) AS customer_count,
    SUM(spend_usd) AS decile_usd_total,
    ROUND(AVG(spend_usd), 2) AS avg_customer_usd
FROM deciles
GROUP BY 1
ORDER BY 1;

-- name: Q48_transaction_lifecycle_latency_p50_p95
SELECT
    channel,
    COUNT(*) AS settled_count,
    ROUND(PERCENTILE_CONT(0.50) WITHIN GROUP (ORDER BY EPOCH(CAST(settled_at AS TIMESTAMP)) - EPOCH(CAST(event_time AS TIMESTAMP))), 2) AS p50_settlement_sec,
    ROUND(PERCENTILE_CONT(0.95) WITHIN GROUP (ORDER BY EPOCH(CAST(settled_at AS TIMESTAMP)) - EPOCH(CAST(event_time AS TIMESTAMP))), 2) AS p95_settlement_sec
FROM transactions
WHERE status = 'settled' AND settled_at IS NOT NULL
GROUP BY 1
ORDER BY settled_count DESC;

-- name: Q49_status_transition_funnel
SELECT
    COALESCE(CAST(previous_status AS VARCHAR), 'INITIAL') AS from_status,
    CAST(new_status AS VARCHAR) AS to_status,
    COUNT(*) AS transition_count
FROM transaction_status_history
GROUP BY 1, 2
ORDER BY transition_count DESC;

-- name: Q50_mcc_risk_tier_exposure
SELECT
    c.risk_tier,
    m.category AS merchant_category,
    COUNT(*) AS tx_count,
    SUM(CAST(t.usd_equivalent_amount AS DECIMAL(18,4))) AS exposure_usd,
    ROUND(AVG(CAST(m.risk_score AS DOUBLE)), 2) AS avg_merchant_risk_score
FROM transactions t
JOIN customers c ON t.customer_id = c.customer_id
JOIN merchants m ON t.merchant_id = m.merchant_id
GROUP BY 1, 2
ORDER BY exposure_usd DESC
LIMIT 50;

-- name: Q51_weekend_vs_weekday_settlement_shift
SELECT
    CASE
        WHEN EXTRACT(DOW FROM CAST(event_time AS TIMESTAMP)) IN (5, 6) THEN 'GCC_Weekend_Fri_Sat'
        ELSE 'GCC_Weekday_Sun_Thu'
    END AS calendar_bucket,
    COUNT(*) AS tx_count,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS total_usd,
    ROUND(AVG(CAST(usd_equivalent_amount AS DECIMAL(18,4))), 2) AS avg_usd
FROM transactions
GROUP BY 1;

-- name: Q52_rolling_7d_failure_spike_detector
WITH daily_rates AS (
    SELECT
        CAST(event_time AS DATE) AS tx_date,
        COUNT(*) AS total_cnt,
        ROUND(100.0 * SUM(CASE WHEN status = 'failed' THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0), 2) AS fail_pct
    FROM transactions
    GROUP BY 1
)
SELECT
    tx_date,
    total_cnt,
    fail_pct,
    ROUND(AVG(fail_pct) OVER (ORDER BY tx_date ROWS BETWEEN 6 PRECEDING AND CURRENT ROW), 2) AS rolling_7d_fail_pct
FROM daily_rates
ORDER BY tx_date DESC;

-- name: Q53_multi_currency_account_holdings
WITH cust_ccy AS (
    SELECT
        customer_id,
        COUNT(DISTINCT currency) AS distinct_currencies,
        COUNT(*) AS account_count,
        SUM(CAST(current_balance AS DECIMAL(18,4))) AS nominal_balance_sum
    FROM accounts
    GROUP BY 1
)
SELECT
    distinct_currencies,
    COUNT(*) AS customer_count,
    ROUND(AVG(account_count), 2) AS avg_accounts
FROM cust_ccy
GROUP BY 1
ORDER BY distinct_currencies DESC;

-- name: Q54_reconciliation_hash_summary
SELECT
    currency,
    status,
    COUNT(*) AS record_count,
    SUM(CAST(amount AS DECIMAL(18,4))) AS native_sum,
    SUM(CAST(usd_equivalent_amount AS DECIMAL(18,4))) AS usd_sum
FROM transactions
GROUP BY 1, 2
ORDER BY 1, 2;
