WITH entry_agg AS (
    SELECT
        transaction_id,
        COUNT(*) AS entry_count,
        SUM(CASE WHEN entry_direction = 'DEBIT' THEN amount ELSE 0 END) AS total_debits,
        SUM(CASE WHEN entry_direction = 'CREDIT' THEN amount ELSE 0 END) AS total_credits
    FROM {{ ref('stg_transaction_entries') }}
    GROUP BY transaction_id
)
SELECT
    t.*,
    COALESCE(e.entry_count, 0) AS entry_count,
    {{ numeric_money('COALESCE(e.total_debits, 0)') }} AS total_debits,
    {{ numeric_money('COALESCE(e.total_credits, 0)') }} AS total_credits,
    {{ numeric_money('COALESCE(e.total_debits, 0) - COALESCE(e.total_credits, 0)') }} AS net_ledger_imbalance,
    CASE
        WHEN t.status IN ('settled', 'reversed', 'refunded')
             AND COALESCE(e.total_debits, 0) = COALESCE(e.total_credits, 0)
             AND COALESCE(e.entry_count, 0) >= 2
        THEN TRUE
        WHEN t.status IN ('pending', 'authorized', 'failed')
             AND COALESCE(e.total_debits, 0) = COALESCE(e.total_credits, 0)
        THEN TRUE
        ELSE FALSE
    END AS is_ledger_balanced
FROM {{ ref('stg_transactions') }} AS t
LEFT JOIN entry_agg AS e
  ON t.transaction_id = e.transaction_id
