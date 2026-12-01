{#
  Select from `relation`, translating Dagster-org Salesforce user ids in `columns`
  to Prefect-org ids via the salesforce_user_id_map seed. Unmapped ids pass through,
  and column order is unchanged.
#}
{% macro map_salesforce_user_ids(relation, columns=['owner_id']) -%}
    select
        src.* replace (
            {%- for col in columns %}
            coalesce(user_map_{{ loop.index }}.new_user_id, src.{{ col }}) as {{ col }}{{ ',' if not loop.last }}
            {%- endfor %}
        )
    from {{ relation }} as src
    {%- for col in columns %}
    left join {{ ref('salesforce_user_id_map') }} as user_map_{{ loop.index }}
        on src.{{ col }} = user_map_{{ loop.index }}.old_user_id
    {%- endfor %}
{%- endmacro %}
