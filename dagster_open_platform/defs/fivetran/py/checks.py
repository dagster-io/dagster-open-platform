from dagster import AssetCheckResult, Definitions, asset_check
from dagster.components import definitions
from dagster_snowflake import SnowflakeResource


@asset_check(asset=["fivetran", "salesforce_prefect", "account"])
def account_has_valid_org_id(snowflake: SnowflakeResource) -> AssetCheckResult:
    with snowflake.get_connection() as conn:
        cur = conn.cursor()
        cur.execute("""
            select prefect_cloud_account_id_c as org_id
            from fivetran.salesforce_prefect.account
            where prefect_cloud_account_id_c not regexp '\\\\d+' and not is_deleted and record_source_org_name_c = 'Dagster'
        """)
        result = cur.fetch_pandas_all()
    return AssetCheckResult(
        passed=bool(len(result.index) == 0),
        metadata={
            "org_ids": result["ORG_ID"].to_list(),
        },
    )


@definitions
def defs():
    return Definitions(
        asset_checks=[account_has_valid_org_id],
    )
