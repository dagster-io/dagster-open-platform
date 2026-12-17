{#
    Compass org events of the given types from the US event feed, for the Compass event models.

    The feed stores asset keys as `a/b` and payloads as text. Both are converted to the JSON forms
    these models have always exposed. `created_at` stays TIMESTAMP_TZ: the existing tables were
    built from Sling's main-shard `timestamp`, which is TZ, and incremental runs can't change it.
    Don't copy the NTZ cast from `stg_cloud_product__event_logs`.
#}
{% macro compass_streamline_events(event_types) -%}
    select
        e.event_log_id,
        e.organization_id,
        e.deployment_id,
        e.run_id,
        e.dagster_event_type,
        '["' || array_to_string(split(e.asset_key, '/'), '", "') || '"]' as asset_key,
        e.step_key,
        try_parse_json(e.event_data) as event_data,
        e.created_at
    from {{ source('streamline', 'streamline_events') }} e
    inner join {{ ref('compass_organization_ids') }} using (organization_id)
    where e.dagster_event_type in ('{{ event_types | join("', '") }}')
    {% if is_incremental() %}
        and e.created_at >= dateadd('day', -7, date('{{ var('min_date') }}'))
        and e.created_at <= dateadd('day', 1, date('{{ var('max_date') }}'))
    {% elif target.name == 'prod' %}
        and e.created_at > dateadd('month', -1, current_date)
    {% else %}
        and e.created_at > current_date - 14
    {% endif %}
{%- endmacro %}
