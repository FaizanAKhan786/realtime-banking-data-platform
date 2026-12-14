SELECT
    entry_id,
    transaction_id,
    account_id,
    UPPER(entry_direction) AS entry_direction,
    {{ numeric_money('amount') }} AS amount,
    UPPER(currency) AS currency,
    {{ numeric_money('balance_after') }} AS balance_after,
    CAST(entry_sequence AS INTEGER) AS entry_sequence,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'transaction_entries') }}
WHERE entry_id IS NOT NULL
