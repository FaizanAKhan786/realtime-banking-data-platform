SELECT
    lp.loan_payment_id,
    lp.loan_id,
    lp.transaction_id,
    l.customer_id,
    l.branch_id,
    l.loan_type,
    lp.installment_number,
    lp.principal_paid,
    lp.interest_paid,
    lp.total_paid,
    lp.currency,
    lp.due_date,
    lp.paid_at,
    CASE WHEN CAST(lp.paid_at AS DATE) > lp.due_date THEN TRUE ELSE FALSE END AS is_late_payment
FROM {{ ref('stg_loan_payments') }} AS lp
INNER JOIN {{ ref('stg_loans') }} AS l
  ON lp.loan_id = l.loan_id
