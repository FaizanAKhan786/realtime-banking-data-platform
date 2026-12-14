SELECT
    {{ surrogate_key_sha256(['merchant_id']) }} AS merchant_sk,
    merchant_id,
    merchant_code,
    merchant_name,
    mcc,
    category,
    country,
    city,
    settlement_currency,
    risk_score,
    is_active,
    updated_at
FROM {{ ref('stg_merchants') }}
