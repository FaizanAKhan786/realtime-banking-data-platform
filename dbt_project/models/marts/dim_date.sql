WITH distinct_dates AS (
    SELECT DISTINCT CAST(event_time AS DATE) AS date_day
    FROM {{ ref('stg_transactions') }}
    UNION
    SELECT DISTINCT due_date AS date_day
    FROM {{ ref('stg_loan_payments') }}
)
SELECT
    {% if target.type == 'redshift' %}
        CAST(TO_CHAR(date_day, 'YYYYMMDD') AS INTEGER) AS date_key,
    {% else %}
        CAST(STRFTIME(date_day, '%Y%m%d') AS INTEGER) AS date_key,
    {% endif %}
    date_day,
    EXTRACT(YEAR FROM date_day) AS year_num,
    EXTRACT(MONTH FROM date_day) AS month_num,
    EXTRACT(DAY FROM date_day) AS day_of_month,
    EXTRACT(DOW FROM date_day) AS day_of_week,
    CASE WHEN EXTRACT(DOW FROM date_day) IN (5, 6) THEN TRUE ELSE FALSE END AS is_gcc_weekend
FROM distinct_dates
ORDER BY date_day
