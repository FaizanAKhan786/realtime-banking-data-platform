{% macro as_of_customer_join(fact_alias, snap_alias, customer_col, event_time_col) -%}
    LEFT JOIN {{ ref('snap_customers') }} AS {{ snap_alias }}
      ON {{ fact_alias }}.{{ customer_col }} = {{ snap_alias }}.customer_id
     AND CAST({{ fact_alias }}.{{ event_time_col }} AS TIMESTAMP) >= CAST({{ snap_alias }}.dbt_valid_from AS TIMESTAMP)
     AND (
          {{ snap_alias }}.dbt_valid_to IS NULL
          OR CAST({{ fact_alias }}.{{ event_time_col }} AS TIMESTAMP) < CAST({{ snap_alias }}.dbt_valid_to AS TIMESTAMP)
     )
{%- endmacro %}
