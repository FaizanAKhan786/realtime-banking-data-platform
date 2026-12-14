SELECT
    transaction_id,
    customer_id,
    branch_id,
    transaction_type,
    channel,
    currency,
    fee_amount,
    amount AS gross_transaction_amount,
    event_time,
    CAST(event_time AS DATE) AS fee_date
FROM {{ ref('stg_transactions') }}
WHERE fee_amount > 0
