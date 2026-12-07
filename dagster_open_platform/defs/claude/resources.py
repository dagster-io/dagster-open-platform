from dagster import ConfigurableResource


# Admin API resource for usage and cost data
class AnthropicAdminResource(ConfigurableResource):
    """Resource for accessing Anthropic Admin API endpoints."""

    admin_api_key: str
