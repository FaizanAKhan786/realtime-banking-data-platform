SELECT
    t.transaction_id,
    t.customer_id,
    t.event_time,
    COALESCE(s.segment, c.segment) AS segment_at_event_time,
    COALESCE(s.risk_tier, c.risk_tier) AS risk_tier_at_event_time,
    COALESCE(s.kyc_status, c.kyc_status) AS kyc_status_at_event_time,
    s.dbt_scd_id AS customer_scd_key
FROM {{ ref('stg_transactions') }} AS t
{{ as_of_customer_join('t', 's', 'customer_id', 'event_time') }}
LEFT JOIN {{ ref('stg_customers') }} AS c
  ON t.customer_id = c.customer_id
