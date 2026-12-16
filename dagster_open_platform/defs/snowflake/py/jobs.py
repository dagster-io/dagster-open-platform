from dagster import Config, ResourceParam, job, op
from dagster_snowflake import SnowflakeConnection


class DatabaseCloneConfig(Config):
    pull_request_id: str


@op
def drop_database_clone(
    config: DatabaseCloneConfig,
    snowflake: ResourceParam[SnowflakeConnection],
):
    """Drops a clone of the Purina Snowflake database associated with a Pull Request,
    based on the pull request id provided in the config.
    """
    with snowflake.get_connection() as conn:
        cursor = conn.cursor()
        cursor.execute(
            f"CALL UTIL_DB.PUBLIC.CLEANUP_DATABASE_CLONE('PURINA', '{config.pull_request_id}')"
        )
        cursor.execute(
            f"CALL UTIL_DB.PUBLIC.CLEANUP_DATABASE_CLONE('DWH_REPORTING', '{config.pull_request_id}')"
        )


@job(
    config={
        "ops": {
            "drop_database_clone": {
                "config": {
                    "pull_request_id": {"env": "DAGSTER_CLOUD_PULL_REQUEST_ID"},
                }
            }
        },
    },
    description="""Drops the PURINA and DWH_REPORTING clones for a closed Pull Request.
Launched daily by the `drop_old_database_clones` sensor. The dbt-checks GitHub Action also
drops clones when a PR closes, and `inactive_snowflake_clones` sweeps any left after 14 days
of inactivity.
""",
)
def drop_database_clones() -> None:
    drop_database_clone()
