SELECT DISTINCT
    {{ surrogate_key_sha256(['channel']) }} AS channel_key,
    channel AS channel_code,
    CASE
        WHEN channel IN ('mobile_app', 'web_portal', 'api_gateway') THEN 'digital'
        ELSE 'physical_or_rail'
    END AS channel_group
FROM {{ ref('stg_transactions') }}
