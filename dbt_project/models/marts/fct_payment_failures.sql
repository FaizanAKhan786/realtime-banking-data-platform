SELECT
    transaction_id,
    customer_id,
    branch_id,
    merchant_id,
    transaction_type,
    channel,
    currency,
    amount,
    usd_equivalent_amount,
    COALESCE(failure_reason, 'UNSPECIFIED') AS failure_reason,
    event_time
FROM {{ ref('stg_transactions') }}
WHERE status = 'failed'
