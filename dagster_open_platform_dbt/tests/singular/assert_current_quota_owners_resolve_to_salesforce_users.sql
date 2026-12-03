-- Warns when a rep with a quota this quarter or next has no active Salesforce user, usually because
-- their Dagster-org id is missing from salesforce_user_id_map. Those reps get a $0 placeholder
-- opportunity every day in sales_placeholder_opportunities.
-- us_only: the quota staging models only exist in the US deployment.
{{ config(severity="warn", tags=["us_only"]) }}

with current_quarters as (
    select fiscal_quarter_name from {{ ref('time_spine') }} where date_day = current_date()
    union
    select next_fiscal_quarter_name from {{ ref('time_spine') }} where date_day = current_date()
),

quotas as (
    select owner_id, owner_name, fiscal_quarter_name, value from {{ ref('stg_google_drive__sales_rep_quotas') }}
    union all
    select owner_id, owner_name, fiscal_quarter_name, value from {{ ref('stg_google_drive__nb_sales_rep_quotas') }}
),

current_quota_owners as (
    select distinct quotas.owner_id, quotas.owner_name
    from quotas
    inner join current_quarters on quotas.fiscal_quarter_name = current_quarters.fiscal_quarter_name
    where quotas.owner_id is not null and coalesce(quotas.value, 0) != 0
),

mapped as (
    {{ map_salesforce_user_ids('current_quota_owners') }}
)

select mapped.owner_id, mapped.owner_name
from mapped
left join {{ ref('stg_salesforce__users') }} as users
    on mapped.owner_id = users.user_id
    and users.is_active
where users.user_id is null
