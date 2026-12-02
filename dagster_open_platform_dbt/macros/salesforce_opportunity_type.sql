{#- The Prefect org renamed the Upsell type to Existing Business; keep Upsell so it matches the history -#}
{% macro salesforce_opportunity_type(column) -%}
    iff({{ column }} = 'Existing Business', 'Upsell', {{ column }})
{%- endmacro %}
