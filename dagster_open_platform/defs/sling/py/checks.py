from collections.abc import Sequence
from dataclasses import dataclass
from itertools import pairwise

import dagster as dg
from dagster._core.definitions.metadata import TableMetadataSet
from dagster.components import definitions
from dagster_open_platform.utils.environment_helpers import (
    get_environment,
    get_schema_for_environment,
)
from dagster_snowflake import SnowflakeResource

# Source partitions are dropped after 7 days, so lag past that loses data for good.
MAX_LAG_HOURS = 6
# A single capped load is normal while catching up after a stall.
CAPPED_LOADS_TO_WARN = 2

_SHARD_SCHEMAS = {"main": "cloud_product", "shard1": "cloud_product_shard1"}
_CHECK_CRON = "15 * * * *"


@dataclass(frozen=True)
class _Stream:
    table: str
    shards: Sequence[str]
    # Selects the newest replicated row's timestamp; formatted with the target schema.
    newest_row_sql: str
    # Set only for append-only streams, where a row-count delta equals rows loaded.
    row_cap: int | None


def _newest_column(table: str, column: str) -> str:
    return f"select max({column}) from {{schema}}.{table}"


STREAMS = [
    # run_tags has no timestamp; date its newest rows by their run. Several rows are
    # sampled so a runs load that trails run_tags by a few minutes still matches.
    _Stream(
        table="run_tags",
        shards=["main", "shard1"],
        newest_row_sql="""
            select max(runs.create_timestamp)
            from {schema}.runs as runs
            join (
                select run_id
                from {schema}.run_tags
                where id > (select max(id) - 100000 from {schema}.run_tags)
                order by id desc
                limit 1000
            ) as tags on runs.run_id = tags.run_id
            -- Bounds the scan; runs older than the 7-day source retention fail anyway.
            where runs.create_timestamp > dateadd('day', -7, sysdate())
        """,
        row_cap=500_000,
    ),
    # runs merges on id, so its row-count delta is not the number of rows loaded.
    _Stream(
        table="runs",
        shards=["main", "shard1"],
        newest_row_sql=_newest_column("runs", "update_timestamp"),
        row_cap=None,
    ),
    _Stream(
        table="audit_log",
        shards=["main"],
        newest_row_sql=_newest_column("audit_log", "create_timestamp"),
        row_cap=500_000,
    ),
]


def _snowflake_schema(shard: str) -> str:
    """Mirrors the SLING_DB_* connections in resources.py."""
    database = "sling" if get_environment() == "PROD" else "sandbox"
    return f"{database}.{get_schema_for_environment(_SHARD_SCHEMAS[shard].upper())}"


def _lag_check_result(lag_hours: float | None) -> dg.AssetCheckResult:
    return dg.AssetCheckResult(
        passed=lag_hours is not None and lag_hours < MAX_LAG_HOURS,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={"lag_hours": lag_hours},
    )


def _capped_loads(row_counts: Sequence[int], row_cap: int) -> int:
    """Count consecutive capped loads, newest first, given row counts ordered newest first."""
    capped = 0
    for newer, older in pairwise(row_counts):
        if newer - older < row_cap:
            break
        capped += 1
    return capped


def _row_cap_check_result(row_counts: Sequence[int], row_cap: int) -> dg.AssetCheckResult:
    """Fails on too many capped loads, or when row counts are missing so loads can't be measured."""
    capped = _capped_loads(row_counts, row_cap)
    return dg.AssetCheckResult(
        passed=len(row_counts) > CAPPED_LOADS_TO_WARN and capped < CAPPED_LOADS_TO_WARN,
        severity=dg.AssetCheckSeverity.WARN,
        metadata={
            "consecutive_capped_loads": capped,
            "loads_with_row_count": len(row_counts),
            "row_cap": row_cap,
        },
    )


def _build_lag_check(asset_key: dg.AssetKey, query: str) -> dg.AssetChecksDefinition:
    @dg.asset_check(
        asset=asset_key,
        name="newest_row_is_recent",
        description=f"The newest replicated row is less than {MAX_LAG_HOURS} hours old.",
        automation_condition=dg.AutomationCondition.cron_tick_passed(_CHECK_CRON),
    )
    def _check(snowflake: SnowflakeResource) -> dg.AssetCheckResult:
        with snowflake.get_connection() as conn:
            cur = conn.cursor()
            # Columns are NTZ holding UTC or TZ stored at UTC; casting to NTZ keeps both in UTC.
            cur.execute(f"""
                select datediff('minute', newest::timestamp_ntz, sysdate()) / 60
                from ({query}) as t(newest)
            """)
            row = cur.fetchone()
        lag = row[0] if row else None  # type: ignore
        return _lag_check_result(float(lag) if lag is not None else None)

    return _check


def _build_row_cap_check(asset_key: dg.AssetKey, row_cap: int) -> dg.AssetChecksDefinition:
    @dg.asset_check(
        asset=asset_key,
        name="loads_under_row_cap",
        description=(
            f"The last {CAPPED_LOADS_TO_WARN} loads did not all hit the {row_cap:,}-row cap, "
            "which would mean the replication is falling behind its source."
        ),
        automation_condition=dg.AutomationCondition.cron_tick_passed(_CHECK_CRON),
    )
    def _check(context: dg.AssetCheckExecutionContext) -> dg.AssetCheckResult:
        records = context.instance.fetch_materializations(
            asset_key, limit=CAPPED_LOADS_TO_WARN + 1
        ).records
        row_counts = []
        for record in records:
            materialization = record.asset_materialization
            row_count = (
                TableMetadataSet.extract(materialization.metadata).row_count
                if materialization
                else None
            )
            if row_count is None:
                break
            row_counts.append(row_count)
        return _row_cap_check_result(row_counts, row_cap)

    return _check


def build_checks() -> list[dg.AssetChecksDefinition]:
    checks = []
    for stream in STREAMS:
        for shard in stream.shards:
            asset_key = dg.AssetKey(["sling", _SHARD_SCHEMAS[shard], stream.table])
            query = stream.newest_row_sql.format(schema=_snowflake_schema(shard))
            checks.append(_build_lag_check(asset_key, query))
            if stream.row_cap is not None:
                checks.append(_build_row_cap_check(asset_key, stream.row_cap))
    return checks


@definitions
def defs() -> dg.Definitions:
    return dg.Definitions(asset_checks=build_checks())
