{# The salesforce_prefect connector syncs Prefect and Dagster records; these scope a model to Dagster by the account's org. #}

{% macro salesforce_dagster_account_ids() -%}
    select id from {{ source('salesforce', 'account') }} where record_source_org_name_c = 'Dagster'
{%- endmacro %}

{% macro salesforce_dagster_opportunity_ids() -%}
    select id from {{ source('salesforce', 'opportunity') }}
    where account_id in ({{ salesforce_dagster_account_ids() }})
{%- endmacro %}

{# Maps a Salesforce id from either Dagster's old org or salesforce_prefect to the salesforce_prefect id. #}

{% macro salesforce_dagster_account_id_map() -%}
    select id as source_id, id as account_id
    from {{ source('salesforce', 'account') }}
    where record_source_org_name_c = 'Dagster' and not is_deleted
    union all
    select dagster_account_id_c, id
    from {{ source('salesforce', 'account') }}
    where record_source_org_name_c = 'Dagster' and not is_deleted and dagster_account_id_c is not null
{%- endmacro %}

{% macro salesforce_dagster_opportunity_id_map() -%}
    select id as source_id, id as opportunity_id
    from {{ source('salesforce', 'opportunity') }}
    where not is_deleted and account_id in ({{ salesforce_dagster_account_ids() }})
    union all
    select dagster_opportunity_id_c, id
    from {{ source('salesforce', 'opportunity') }}
    where not is_deleted and account_id in ({{ salesforce_dagster_account_ids() }})
        and dagster_opportunity_id_c is not null
{%- endmacro %}

{#
  Select from `relation`, translating Dagster-org opportunity and account ids to salesforce_prefect ids.
  Unmapped ids pass through, and column order is unchanged.
  Opportunities map on dagster_opportunity_id_c alone: some migrated ones sit on accounts not tagged 'Dagster'.
  Two opportunities can carry the same old id; the earliest-created one keeps the history.
#}
{% macro map_salesforce_dagster_ids(relation, opportunity_columns=['opportunity_id'], account_columns=['account_id']) -%}
    {%- set opportunity_id_map -%}
        select dagster_opportunity_id_c as source_id, id as opportunity_id
        from {{ source('salesforce', 'opportunity') }}
        where not is_deleted and dagster_opportunity_id_c is not null
        qualify row_number() over (partition by dagster_opportunity_id_c order by created_date, id) = 1
    {%- endset -%}
    {%- set mappings = [] -%}
    {%- for col in opportunity_columns -%}
        {%- do mappings.append((col, opportunity_id_map, 'opportunity_id')) -%}
    {%- endfor -%}
    {%- for col in account_columns -%}
        {%- do mappings.append((col, salesforce_dagster_account_id_map(), 'account_id')) -%}
    {%- endfor -%}
    select
        src.* replace (
            {%- for col, _, id_col in mappings %}
            coalesce(id_map_{{ loop.index }}.{{ id_col }}, src.{{ col }}) as {{ col }}{{ ',' if not loop.last }}
            {%- endfor %}
        )
    from {{ relation }} as src
    {%- for col, id_map, _ in mappings %}
    left join ({{ id_map }}) as id_map_{{ loop.index }}
        on src.{{ col }} = id_map_{{ loop.index }}.source_id
    {%- endfor %}
{%- endmacro %}
