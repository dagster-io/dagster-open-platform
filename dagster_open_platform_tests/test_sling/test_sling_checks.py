import dagster as dg
from dagster_open_platform.defs.sling.py.checks import (
    MAX_LAG_HOURS,
    _build_row_cap_check,
    _capped_loads,
    _lag_check_result,
    _row_cap_check_result,
    build_checks,
)


def test_lag_check_result() -> None:
    assert _lag_check_result(0.5).passed
    assert not _lag_check_result(MAX_LAG_HOURS).passed
    # An empty table has no newest row.
    assert not _lag_check_result(None).passed


def test_row_cap_check_result() -> None:
    cap = 100
    # Row counts are newest first; each delta is one load.
    assert _capped_loads([300, 200, 100], cap) == 2
    assert _capped_loads([300, 250, 150], cap) == 0
    assert _capped_loads([300, 200, 150], cap) == 1
    assert _capped_loads([300], cap) == 0
    assert _capped_loads([], cap) == 0

    assert not _row_cap_check_result([300, 200, 100], cap).passed
    # One capped load while catching up is not enough to warn.
    assert _row_cap_check_result([300, 200, 150], cap).passed
    # Missing row counts mean loads can't be measured, which should not pass silently.
    assert not _row_cap_check_result([300], cap).passed


def test_build_checks_covers_expected_streams() -> None:
    check_keys = {key for check in build_checks() for key in check.check_keys}
    by_asset: dict[str, set[str]] = {}
    for key in check_keys:
        by_asset.setdefault(key.asset_key.to_user_string(), set()).add(key.name)

    both = {"newest_row_is_recent", "loads_under_row_cap"}
    assert by_asset == {
        "sling/cloud_product/run_tags": both,
        "sling/cloud_product_shard1/run_tags": both,
        "sling/cloud_product/runs": {"newest_row_is_recent"},
        "sling/cloud_product_shard1/runs": {"newest_row_is_recent"},
        "sling/cloud_product/audit_log": both,
    }


def _run_row_cap_check(row_counts: list[int]) -> dg.AssetCheckResult:
    asset_key = dg.AssetKey(["sling", "cloud_product", "run_tags"])
    check = _build_row_cap_check(asset_key, row_cap=100)
    with dg.instance_for_test() as instance:
        for row_count in row_counts:
            instance.report_runless_asset_event(
                dg.AssetMaterialization(asset_key, metadata={"dagster/row_count": row_count})
            )
        result = check(dg.build_asset_check_context(instance=instance))
    assert isinstance(result, dg.AssetCheckResult)
    return result


def test_row_cap_check_reads_row_counts_from_materializations() -> None:
    # Materialized oldest first, so each load adds exactly the cap.
    capped = _run_row_cap_check([100, 200, 300])
    assert not capped.passed
    assert capped.metadata["consecutive_capped_loads"].value == 2

    under_cap = _run_row_cap_check([100, 150, 220])
    assert under_cap.passed
    assert under_cap.metadata["loads_with_row_count"].value == 3
