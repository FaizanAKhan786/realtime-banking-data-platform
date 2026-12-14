SELECT
    {{ surrogate_key_sha256(['branch_id']) }} AS branch_sk,
    branch_id,
    branch_code,
    branch_name,
    country,
    city,
    region,
    swift_code,
    is_active,
    updated_at
FROM {{ ref('stg_branches') }}
