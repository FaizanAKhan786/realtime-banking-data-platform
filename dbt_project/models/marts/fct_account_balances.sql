SELECT
    a.account_id,
    a.customer_id,
    a.branch_id,
    a.account_type,
    a.currency,
    a.current_balance,
    a.available_balance,
    a.daily_limit,
    a.status,
    {{ current_utc_timestamp() }} AS snapshot_at
FROM {{ ref('stg_accounts') }} AS a
