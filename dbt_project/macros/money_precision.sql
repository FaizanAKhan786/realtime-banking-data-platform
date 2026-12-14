{% macro numeric_money(expr) -%}
    CAST({{ expr }} AS NUMERIC(18, 4))
{%- endmacro %}

{% macro surrogate_key_sha256(cols) -%}
    {% if target.type == 'redshift' %}
        SHA2({{ cols | join(" || '|' || ") }}, 256)
    {% else %}
        SHA256({{ cols | join(" || '|' || ") }})
    {% endif %}
{%- endmacro %}

{% macro current_utc_timestamp() -%}
    {% if target.type == 'redshift' %}
        GETDATE()
    {% else %}
        CURRENT_TIMESTAMP
    {% endif %}
{%- endmacro %}
