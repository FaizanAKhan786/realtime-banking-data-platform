{{
    config(
        materialized='incremental',
        unique_key='transaction_id',
        incremental_strategy='delete+insert'
    )
}}

SELECT
    t.transaction_id,
    t.idempotency_key,
    t.reference_number,
    t.source_account_id,
    t.destination_account_id,
    t.customer_id,
    t.branch_id,
    t.merchant_id,
    t.transaction_type,
    t.channel,
    t.currency,
    t.amount,
    t.fee_amount,
    t.usd_equivalent_amount,
    t.status,
    t.failure_reason,
    t.event_time,
    CAST(t.event_time AS DATE) AS event_date,
    t.settled_at,
    t.updated_at,
    t.entry_count,
    t.total_debits,
    t.total_credits,
    t.net_ledger_imbalance,
    t.is_ledger_balanced,
    a.segment_at_event_time,
    a.risk_tier_at_event_time,
    a.customer_scd_key
FROM {{ ref('int_ledger_reconciled_transactions') }} AS t
LEFT JOIN {{ ref('int_customer_as_of_attributes') }} AS a
  ON t.transaction_id = a.transaction_id
{% if is_incremental() %}
WHERE t.updated_at >= (
    SELECT COALESCE(MAX(updated_at), CAST('1970-01-01 00:00:00' AS TIMESTAMP))
    FROM {{ this }}
)
{% endif %}
