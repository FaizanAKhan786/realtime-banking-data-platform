SELECT
    dbt_scd_id AS customer_scd_key,
    customer_id,
    customer_ref,
    full_name,
    country,
    city,
    segment,
    kyc_status,
    risk_tier,
    home_branch_id,
    is_active,
    dbt_valid_from AS effective_from,
    dbt_valid_to AS effective_to,
    CASE WHEN dbt_valid_to IS NULL THEN TRUE ELSE FALSE END AS is_current
FROM {{ ref('snap_customers') }}
