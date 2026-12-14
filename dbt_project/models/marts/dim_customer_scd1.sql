SELECT
    {{ surrogate_key_sha256(['customer_id']) }} AS customer_sk,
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
    updated_at
FROM {{ ref('stg_customers') }}
