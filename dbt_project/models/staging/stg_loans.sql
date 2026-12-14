SELECT
    loan_id,
    loan_number,
    customer_id,
    account_id,
    branch_id,
    LOWER(loan_type) AS loan_type,
    UPPER(currency) AS currency,
    {{ numeric_money('principal_amount') }} AS principal_amount,
    {{ numeric_money('outstanding_balance') }} AS outstanding_balance,
    CAST(interest_rate_bps AS INTEGER) AS interest_rate_bps,
    CAST(term_months AS INTEGER) AS term_months,
    LOWER(status) AS status,
    CAST(disbursed_at AS TIMESTAMP) AS disbursed_at,
    CAST(maturity_date AS DATE) AS maturity_date,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'loans') }}
WHERE loan_id IS NOT NULL
