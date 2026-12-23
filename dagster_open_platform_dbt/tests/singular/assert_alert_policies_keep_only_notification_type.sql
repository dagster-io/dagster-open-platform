-- Alert policies keep only the type of their notification settings.
select
    region,
    alert_policy_id
from {{ ref('stg_cloud_product__alert_policies') }}
where array_size(
    array_except(object_keys(serialized_alert_policy:notification_service::object), ['__class__'])
) > 0
