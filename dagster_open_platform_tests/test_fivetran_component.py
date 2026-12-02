from types import SimpleNamespace
from unittest.mock import MagicMock

import dagster as dg
import pytest
from dagster_open_platform.lib.fivetran.component import _execute_connection_setup_tests


def _response(
    status_code: int = 200, test_status: str = "PASSED", message: str = "bad"
) -> MagicMock:
    response = MagicMock(status_code=status_code, ok=status_code < 400, text="error body")
    response.json.return_value = {
        "data": {
            "setup_tests": [{"title": "Connecting", "status": test_status, "message": message}]
        }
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
