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
