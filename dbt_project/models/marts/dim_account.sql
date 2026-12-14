SELECT
    {{ surrogate_key_sha256(['account_id']) }} AS account_sk,
    account_id,
    account_number,
    customer_id,
    branch_id,
    account_type,
    currency,
    status,
    opened_at,
    updated_at
FROM {{ ref('stg_accounts') }}
