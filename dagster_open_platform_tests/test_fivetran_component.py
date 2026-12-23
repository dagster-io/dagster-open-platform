from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
from dagster_fivetran import FivetranMetadataSet
from dagster_open_platform.lib.fivetran.component import (
    _automation_sensors,
    _check_separate_run_connectors,
    _execute_connection_setup_tests,
)


def _response(
    status_code: int = 200,
    test_status: str = "PASSED",
    message: str = "bad",
    title: str = "Connecting",
) -> MagicMock:
    response = MagicMock(status_code=status_code, ok=status_code < 400, text="error body")
    response.json.return_value = {
        "data": {"setup_tests": [{"title": title, "status": test_status, "message": message}]}
    }
    return response


def _workspace(responses: dict[str, MagicMock]) -> MagicMock:
    workspace = MagicMock()
    workspace.get_or_fetch_workspace_data.return_value = SimpleNamespace(
        connectors_by_id={cid: SimpleNamespace(name=cid) for cid in responses}
    )
    workspace.get_client.return_value._make_request.side_effect = lambda **kwargs: responses[  # noqa: SLF001
        kwargs["endpoint"].split("/")[1]
    ]
    return workspace


def test_setup_tests_pass_when_all_connectors_pass():
    workspace = _workspace({"a": _response(), "b": _response()})

    _execute_connection_setup_tests(MagicMock(), workspace, set())


def test_setup_tests_skip_conflicts():
    workspace = _workspace({"busy": _response(status_code=409), "ok": _response()})

    _execute_connection_setup_tests(MagicMock(), workspace, set())


def test_setup_tests_report_every_failure_after_testing_all_connectors():
    workspace = _workspace(
        {
            "broken": _response(test_status="FAILED"),
            "ok": _response(),
            "unauthorized": _response(status_code=401),
        }
    )

    with pytest.raises(dg.Failure) as exc_info:
        _execute_connection_setup_tests(MagicMock(), workspace, set())

    message = str(exc_info.value)
    assert "2 Fivetran setup test failure(s)" in message
    assert "(broken) setup test 'Connecting' FAILED" in message
    assert "(unauthorized) request failed: HTTP 401" in message
    assert workspace.get_client.return_value._make_request.call_count == 3  # noqa: SLF001


def test_setup_tests_skip_excluded_connectors():
    workspace = _workspace({"excluded": _response(test_status="FAILED"), "ok": _response()})

    _execute_connection_setup_tests(MagicMock(), workspace, {"excluded"})

    tested = [
        call.kwargs["endpoint"]
        for call in workspace.get_client.return_value._make_request.call_args_list  # noqa: SLF001
    ]
    assert tested == ["connections/ok/test"]


def test_setup_tests_warn_on_rate_limits():
    workspace = _workspace(
        {
            "sheets": _response(
                test_status="FAILED",
                message="Rescheduled, reason: Your GSheets connection has exceeded its rate limit.",
            ),
            "ok": _response(),
        }
    )
    context = MagicMock()

    _execute_connection_setup_tests(context, workspace, set())

    assert "(sheets) setup test 'Connecting' FAILED" in context.log.warning.call_args.args[0]


def _timeout_response() -> MagicMock:
    return _response(
        test_status="FAILED", message="Operation timeout.", title="Integration timeout"
    )


def _run_with_response_sequence(*responses: MagicMock | Exception) -> tuple[MagicMock, MagicMock]:
    workspace = _workspace({"slow": _response()})
    make_request = workspace.get_client.return_value._make_request  # noqa: SLF001
    make_request.side_effect = list(responses)
    context = MagicMock()
    _execute_connection_setup_tests(context, workspace, set())
    return context, make_request


def test_setup_tests_retry_timeout_once():
    context, make_request = _run_with_response_sequence(_timeout_response(), _response())

    assert make_request.call_count == 2
    context.log.warning.assert_not_called()


def test_setup_tests_warn_on_repeated_timeout():
    context, make_request = _run_with_response_sequence(_timeout_response(), _timeout_response())

    assert make_request.call_count == 2
    assert "(slow) setup test 'Integration timeout' FAILED" in context.log.warning.call_args.args[0]


def test_setup_tests_fail_when_retry_finds_a_real_failure():
    with pytest.raises(dg.Failure, match=r"\(slow\) setup test 'Connecting' FAILED"):
        _run_with_response_sequence(_timeout_response(), _response(test_status="FAILED"))


def test_setup_tests_warn_on_timeout_when_retry_conflicts():
    context, make_request = _run_with_response_sequence(
        _timeout_response(), _response(status_code=409)
    )

    assert make_request.call_count == 2
    assert "(slow) setup test 'Integration timeout' FAILED" in context.log.warning.call_args.args[0]


def test_setup_tests_fail_when_retry_request_fails():
    with pytest.raises(dg.Failure, match=r"\(slow\) request failed: HTTP 500"):
        _run_with_response_sequence(_timeout_response(), _response(status_code=500))


def test_setup_tests_fail_when_retry_raises():
    with pytest.raises(dg.Failure, match=r"\(slow\) request failed: ConnectionError"):
        _run_with_response_sequence(_timeout_response(), ConnectionError("reset"))


def test_setup_tests_keep_real_failure_reported_with_timeout():
    response = _timeout_response()
    response.json.return_value["data"]["setup_tests"].append(
        {"title": "Connecting", "status": "FAILED", "message": "bad credentials"}
    )

    # A retry would exhaust the sequence and report a StopIteration request failure instead.
    with pytest.raises(dg.Failure, match=r"\(slow\) setup test 'Connecting' FAILED"):
        _run_with_response_sequence(response)


def test_setup_tests_continue_after_request_error():
    workspace = _workspace({"down": _response(), "broken": _response(test_status="FAILED")})
    responses = {"broken": _response(test_status="FAILED")}

    def make_request(**kwargs):
        connector_id = kwargs["endpoint"].split("/")[1]
        if connector_id == "down":
            raise UnboundLocalError("cannot access local variable 'response'")
        return responses[connector_id]

    workspace.get_client.return_value._make_request.side_effect = make_request  # noqa: SLF001

    with pytest.raises(dg.Failure) as exc_info:
        _execute_connection_setup_tests(MagicMock(), workspace, set())

    message = str(exc_info.value)
    assert "2 Fivetran setup test failure(s)" in message
    assert "(down) request failed: UnboundLocalError" in message
    assert "(broken) setup test 'Connecting' FAILED" in message


def test_setup_tests_record_failure_without_message():
    response = _response(test_status="FAILED")
    response.json.return_value = {
        "data": {"setup_tests": [{"title": "Connecting", "status": "FAILED"}]}
    }
    workspace = _workspace({"broken": response})

    with pytest.raises(dg.Failure, match=r"\(broken\) setup test 'Connecting' FAILED"):
        _execute_connection_setup_tests(MagicMock(), workspace, set())


def _connector_assets(connector_id: str, connector_name: str, tables: list[str]):
    metadata = FivetranMetadataSet(connector_id=connector_id, connector_name=connector_name)

    @dg.multi_asset(
        name=f"fivetran_{connector_name}",
        specs=[
            dg.AssetSpec(["fivetran", connector_name, table], metadata={**metadata})
            for table in tables
        ],
    )
    def _assets():
        pass

    return _assets


def _keys(sensor: dg.AutomationConditionSensorDefinition, assets_defs) -> set[str]:
    graph = dg.Definitions(assets=assets_defs).resolve_asset_graph()
    return {key.to_user_string() for key in sensor.asset_selection.resolve(graph)}


@pytest.fixture
def prod_env(monkeypatch):
    monkeypatch.delenv("DAGSTER_ORGANIZATION", raising=False)
    monkeypatch.delenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", raising=False)
    monkeypatch.setenv("DAGSTER_CLOUD_DEPLOYMENT_NAME", "prod")


@pytest.fixture
def branch_env(monkeypatch):
    monkeypatch.delenv("DAGSTER_ORGANIZATION", raising=False)
    monkeypatch.setenv("DAGSTER_CLOUD_IS_BRANCH_DEPLOYMENT", "1")


_TWITTER_TAGS = {"dagster-cloud/ignore-alerts": "long_running_run_alert"}


def _twitter_and_facebook():
    return [
        _connector_assets("movement_swarming", "twitter_ads", ["campaign", "promoted_tweet"]),
        _connector_assets("domain_yes", "facebook_ads", ["ad"]),
    ]


def test_separate_run_connector_gets_its_own_sensor(prod_env):
    assets_defs = _twitter_and_facebook()

    sensors = {
        sensor.name: sensor
        for sensor in _automation_sensors(assets_defs, {"movement_swarming": _TWITTER_TAGS})
    }

    assert set(sensors) == {
        "fivetran_movement_swarming_automation_sensor",
        "fivetran_automation_sensor",
    }
    twitter = sensors["fivetran_movement_swarming_automation_sensor"]
    assert twitter.run_tags == _TWITTER_TAGS
    assert twitter.default_status == dg.DefaultSensorStatus.RUNNING
    assert _keys(twitter, assets_defs) == {
        "fivetran/twitter_ads/campaign",
        "fivetran/twitter_ads/promoted_tweet",
    }
    assert _keys(sensors["fivetran_automation_sensor"], assets_defs) == {"fivetran/facebook_ads/ad"}


def test_separate_run_sensor_is_stopped_outside_prod(branch_env):
    sensors = _automation_sensors(_twitter_and_facebook(), {"movement_swarming": _TWITTER_TAGS})

    assert sensors[0].name == "fivetran_movement_swarming_automation_sensor"
    assert sensors[0].default_status == dg.DefaultSensorStatus.STOPPED


def test_sensor_name_survives_a_connector_rename(prod_env):
    renamed = [_connector_assets("movement_swarming", "x_twitter_ads", ["campaign"])]

    sensors = _automation_sensors(renamed, {"movement_swarming": _TWITTER_TAGS})

    assert sensors[0].name == "fivetran_movement_swarming_automation_sensor"


def test_unknown_separate_run_connector_gets_no_sensor(prod_env):
    assets_defs = _twitter_and_facebook()

    sensors = _automation_sensors(assets_defs, {"typo_id": _TWITTER_TAGS})

    assert [sensor.name for sensor in sensors] == ["fivetran_automation_sensor"]
    assert _keys(sensors[0], assets_defs) == {
        "fivetran/twitter_ads/campaign",
        "fivetran/twitter_ads/promoted_tweet",
        "fivetran/facebook_ads/ad",
    }


def test_only_shared_sensor_without_separate_run_connectors(prod_env):
    assets_defs = [_connector_assets("domain_yes", "facebook_ads", ["ad"])]

    sensors = _automation_sensors(assets_defs, {})

    assert [sensor.name for sensor in sensors] == ["fivetran_automation_sensor"]
    assert _keys(sensors[0], assets_defs) == {"fivetran/facebook_ads/ad"}


def test_excluded_connector_cannot_also_run_separately():
    with pytest.raises(ValueError, match="movement_swarming"):
        _check_separate_run_connectors({"movement_swarming": _TWITTER_TAGS}, {"movement_swarming"})
