-- Fails if a run matches agent_type_overrides rules that disagree, or if fct_runs
-- doesn't carry the matched rule's agent_type.

with run_tags as (
    select
        organization_id,
        deployment_id,
        run_id,
        max(value) as agent_queue
    from {{ ref('stg_cloud_product__run_tags') }}
    where key = '.dagster/agent-queue'
    group by 1, 2, 3
),

matches as (
    select
        fct_runs.run_id,
        fct_runs.agent_type,
        override.agent_type as expected_agent_type
    from {{ ref('fct_runs') }} as fct_runs
    inner join {{ ref('stg_cloud_product__runs') }} as runs
        on fct_runs.organization_id = runs.organization_id
            and fct_runs.deployment_id = runs.deployment_id
            and fct_runs.run_id = runs.run_id
    left join run_tags
        on fct_runs.organization_id = run_tags.organization_id
            and fct_runs.deployment_id = run_tags.deployment_id
            and fct_runs.run_id = run_tags.run_id
    inner join {{ ref('agent_type_overrides') }} as override
        on runs.region = override.region
            and fct_runs.organization_id = override.organization_id
            and (override.code_location_name is null or fct_runs.code_location_name = override.code_location_name)
            and (override.agent_queue is null or run_tags.agent_queue = override.agent_queue)
            and (override.created_after is null or fct_runs.created_at >= override.created_after)
            and (override.created_before is null or fct_runs.created_at < override.created_before)
)

select
    run_id,
    any_value(agent_type) as agent_type,
    array_unique_agg(expected_agent_type) as expected_agent_types
from matches
group by run_id
having count(distinct expected_agent_type) > 1 or any_value(agent_type) != max(expected_agent_type)
