SELECT
    loan_payment_id,
    loan_id,
    transaction_id,
    CAST(installment_number AS INTEGER) AS installment_number,
    {{ numeric_money('principal_paid') }} AS principal_paid,
    {{ numeric_money('interest_paid') }} AS interest_paid,
    {{ numeric_money('total_paid') }} AS total_paid,
    UPPER(currency) AS currency,
    CAST(due_date AS DATE) AS due_date,
    CAST(paid_at AS TIMESTAMP) AS paid_at,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'loan_payments') }}
WHERE loan_payment_id IS NOT NULL
