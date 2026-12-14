SELECT
    transaction_id,
    customer_id,
    branch_id,
    merchant_id,
    channel,
    currency,
    amount,
    usd_equivalent_amount,
    status,
    event_time
FROM {{ ref('stg_transactions') }}
WHERE transaction_type = 'refund' OR status = 'refunded'
