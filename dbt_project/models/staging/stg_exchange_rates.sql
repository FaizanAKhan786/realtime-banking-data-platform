SELECT
    rate_id,
    UPPER(base_currency) AS base_currency,
    UPPER(quote_currency) AS quote_currency,
    CAST(rate AS NUMERIC(18, 8)) AS rate,
    CAST(effective_at AS TIMESTAMP) AS effective_at,
    source,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'exchange_rates') }}
WHERE rate_id IS NOT NULL
