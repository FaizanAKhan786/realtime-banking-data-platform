SELECT
    account_id,
    account_number,
    customer_id,
    branch_id,
    LOWER(account_type) AS account_type,
    UPPER(currency) AS currency,
    {{ numeric_money('current_balance') }} AS current_balance,
    {{ numeric_money('available_balance') }} AS available_balance,
    {{ numeric_money('daily_limit') }} AS daily_limit,
    LOWER(status) AS status,
    CAST(opened_at AS TIMESTAMP) AS opened_at,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'accounts') }}
WHERE account_id IS NOT NULL
