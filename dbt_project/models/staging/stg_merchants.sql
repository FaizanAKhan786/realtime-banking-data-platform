SELECT
    merchant_id,
    merchant_code,
    merchant_name,
    mcc,
    LOWER(category) AS category,
    country,
    city,
    UPPER(settlement_currency) AS settlement_currency,
    settlement_account_id,
    CAST(risk_score AS NUMERIC(5, 2)) AS risk_score,
    CAST(is_active AS BOOLEAN) AS is_active,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'merchants') }}
WHERE merchant_id IS NOT NULL
