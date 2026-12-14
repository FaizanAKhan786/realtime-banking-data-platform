-- Returns any transaction where double-entry DEBIT != CREDIT or settled tx lacks balanced entries
SELECT
    transaction_id,
    status,
    entry_count,
    total_debits,
    total_credits,
    net_ledger_imbalance
FROM {{ ref('fct_transactions') }}
WHERE NOT is_ledger_balanced
   OR ABS(net_ledger_imbalance) > 0.0001
