{% snapshot snap_customers %}

{{
    config(
      target_schema='snapshots',
      unique_key='customer_id',
      strategy='timestamp',
      updated_at='updated_at',
      invalidate_hard_deletes=True,
    )
}}

SELECT
    customer_id,
    customer_ref,
    full_name,
    email,
    country,
    city,
    LOWER(segment) AS segment,
    LOWER(kyc_status) AS kyc_status,
    LOWER(risk_tier) AS risk_tier,
    home_branch_id,
    CAST(is_active AS BOOLEAN) AS is_active,
    CAST(updated_at AS TIMESTAMP) AS updated_at
FROM {{ source('banking_raw', 'customers') }}
WHERE customer_id IS NOT NULL

{% endsnapshot %}
