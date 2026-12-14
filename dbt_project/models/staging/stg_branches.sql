SELECT
    branch_id,
    branch_code,
    branch_name,
    country,
    city,
    region,
    swift_code,
    CAST(is_active AS BOOLEAN) AS is_active,
    CAST(created_at AS TIMESTAMP) AS created_at,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'branches') }}
WHERE branch_id IS NOT NULL
