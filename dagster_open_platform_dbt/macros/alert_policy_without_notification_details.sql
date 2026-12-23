{# Keeps only the type of an alert policy's notification settings. Policies that aren't objects become null. #}
{% macro alert_policy_without_notification_details(serialized_alert_policy) -%}
    iff(
        is_object(parse_json({{ serialized_alert_policy }})),
        object_insert(
            parse_json({{ serialized_alert_policy }}),
            'notification_service',
            object_construct(
                '__class__', parse_json({{ serialized_alert_policy }}):notification_service:__class__
            ),
            true
        ),
        null
    )
{%- endmacro %}
