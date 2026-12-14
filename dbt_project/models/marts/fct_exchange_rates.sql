SELECT
    rate_id,
    base_currency,
    quote_currency,
    rate,
    effective_at,
    source
FROM {{ ref('stg_exchange_rates') }}
