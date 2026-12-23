import json
import re
from collections.abc import Callable, Mapping, Sequence
from functools import cached_property
from http import HTTPStatus
from typing import Annotated, Any, TypeAlias

import dagster as dg
import dagster.components as dg_components
from dagster.components import Component, ComponentLoadContext, Model, Resolvable
from dagster.components.resolved.base import resolve_fields
from dagster.components.utils import TranslatorResolvingInfo
from dagster_fivetran import (
    DagsterFivetranTranslator,
    FivetranConnectorTableProps,
    FivetranMetadataSet,
    FivetranWorkspace,
    build_fivetran_assets_definitions,
)
from dagster_open_platform.utils.environment_helpers import get_environment

log = dg.get_dagster_logger()


def resolve_translation(context: dg_components.ResolutionContext, model):
    info = TranslatorResolvingInfo(
        asset_attributes=model,
        resolution_context=context,
        model_key="translation",
    )
    return lambda base_asset_spec, props: info.get_asset_spec(
        base_asset_spec,
        {
            "props": props,
            "spec": base_asset_spec,
        },
    )


TranslationFn: TypeAlias = Callable[[dg.AssetSpec, FivetranConnectorTableProps], dg.AssetSpec]
ResolvedTranslationFn: TypeAlias = Annotated[
    TranslationFn,
    dg_components.Resolver(
        resolve_translation,
        model_field_type=str | dg_components.AssetAttributesModel,  # type: ignore
    ),
]


_DEFAULT_CRON = "0 0 * * *"


_FIVETRAN_RESCHEDULED_SYNC_STATE = "rescheduled"


class SkipOnRescheduleFivetranWorkspace(FivetranWorkspace):
    """FivetranWorkspace that skips asset materialization when a Fivetran sync is rescheduled.

    Checks the connector's sync_state before triggering a sync. If Fivetran has marked
    the connector as 'rescheduled' (e.g. due to quota limits), the run completes
    successfully without materializing the assets, avoiding an indefinite polling hang.
    """

    def _sync_and_poll(self, context: dg.AssetExecutionContext):
        connector_id = None
        for spec in context.assets_def.specs:
            md = spec.metadata.get("dagster-fivetran/connector_id")
            if md is not None:
                connector_id = md.value if hasattr(md, "value") else str(md)  # type: ignore[union-attr]
                break

        if connector_id:
            connector_details = self.get_client().get_connector_details(connector_id)
            sync_state = connector_details.get("status", {}).get("sync_state", "")
            if sync_state == _FIVETRAN_RESCHEDULED_SYNC_STATE:
                context.log.info(
                    f"Connector '{connector_id}' sync_state is '{_FIVETRAN_RESCHEDULED_SYNC_STATE}'. "
                    "Skipping sync and emitting materialization events to allow downstream assets to proceed."
                )
                for asset_key in context.selected_asset_keys:
                    yield dg.MaterializeResult(
                        asset_key=asset_key,
                        metadata={
                            "skipped_reason": dg.MetadataValue.text(
                                f"Fivetran connector '{connector_id}' was in '{_FIVETRAN_RESCHEDULED_SYNC_STATE}' state; no sync performed."
                            )
                        },
                    )
                return

        yield from super()._sync_and_poll(context)


class ProxyDagsterFivetranTranslator(DagsterFivetranTranslator):
    def __init__(self, fn: TranslationFn, connector_schedules: dict[str, str]):
        self.fn = fn
        self.connector_schedules = connector_schedules

    def get_asset_spec(self, props: FivetranConnectorTableProps) -> dg.AssetSpec:
        base_asset_spec = super().get_asset_spec(props)
        spec = self.fn(base_asset_spec, props)

        cron = self.connector_schedules.get(props.connector_id, _DEFAULT_CRON)
        return spec.replace_attributes(
            automation_condition=dg.AutomationCondition.cron_tick_passed(cron)
            & ~dg.AutomationCondition.in_progress(),
        )


class FivetranWorkspaceModel(Model):
    api_key: str
    api_secret: str
    account_id: str
    disable_schedule_on_trigger: bool


class FivetranComponent(Component, Model, Resolvable):
    """Loads Fivetran connectors as Dagster assets."""

    workspace: Annotated[
        FivetranWorkspace,
        dg_components.Resolver(
            lambda context, model: SkipOnRescheduleFivetranWorkspace(
                **resolve_fields(model, FivetranWorkspaceModel, context)  # type: ignore
            )
        ),
    ]
    translation: ResolvedTranslationFn | None = None
    connection_setup_tests_schedule: str | None = None
    excluded_connector_ids: list[str] | None = None
    connector_schedules: dict[str, str] | None = None
    # Connector id -> run tags. Each gets its own automation sensor, so a slow sync runs alone
    # instead of holding up the shared nightly run.
    separate_run_connectors: dict[str, dict[str, str]] | None = None

    @cached_property
    def translator(self) -> DagsterFivetranTranslator:
        schedules = self.connector_schedules or {}
        fn = (
            self.translation if self.translation else lambda base_asset_spec, props: base_asset_spec
        )
        return ProxyDagsterFivetranTranslator(fn, schedules)

    @classmethod
    def get_additional_scope(cls) -> Mapping[str, Any]:
        return {
            "group_from_db_and_schema": lambda props: (
                f"fivetran_{'_'.join(props.table.split('.')[:-1])}"
            ),
        }

    def build_defs(self, context: ComponentLoadContext) -> dg.Definitions:
        excluded = set(self.excluded_connector_ids or [])
        separate_run_connectors = self.separate_run_connectors or {}
        _check_separate_run_connectors(separate_run_connectors, excluded)
        fivetran_assets = build_fivetran_assets_definitions(
            workspace=self.workspace,
            dagster_fivetran_translator=self.translator,
            connector_selector_fn=(
                (lambda connector: connector.id not in excluded) if excluded else None
            ),
        )

        schedules = []
        if self.connection_setup_tests_schedule:
            schedules.append(
                _connection_setup_tests_schedule(self.connection_setup_tests_schedule, excluded)
            )

        return dg.Definitions(
            assets=fivetran_assets,
            resources={"fivetran": self.workspace},
            schedules=schedules,
            sensors=_automation_sensors(fivetran_assets, separate_run_connectors),
        )


def _check_separate_run_connectors(
    separate_run_connectors: Mapping[str, Mapping[str, str]], excluded: set[str]
) -> None:
    both = sorted(excluded.intersection(separate_run_connectors))
    if both:
        raise ValueError(
            f"Fivetran connectors {both} are in both excluded_connector_ids and "
            "separate_run_connectors."
        )


def _automation_sensors(
    assets_defs: Sequence[dg.AssetsDefinition],
    separate_run_connectors: Mapping[str, Mapping[str, str]],
) -> list[dg.AutomationConditionSensorDefinition]:
    shared_target = dg.AssetSelection.key_prefixes(["fivetran"])
    # Branch deployments and local dev would otherwise trigger real syncs of these connectors.
    default_status = (
        dg.DefaultSensorStatus.RUNNING
        if get_environment() == "PROD"
        else dg.DefaultSensorStatus.STOPPED
    )
    sensors = []
    found = set()
    for assets_def in assets_defs:
        connector_id = FivetranMetadataSet.extract(
            next(iter(assets_def.specs)).metadata
        ).connector_id
        if connector_id is None or connector_id not in separate_run_connectors:
            continue
        found.add(connector_id)
        # The connector id, unlike its name, doesn't change when the connector is renamed.
        name = re.sub(r"[^A-Za-z0-9_]", "_", connector_id)
        connector_target = dg.AssetSelection.assets(*assets_def.keys)
        shared_target = shared_target - connector_target
        sensors.append(
            dg.AutomationConditionSensorDefinition(
                name=f"fivetran_{name}_automation_sensor",
                target=connector_target,
                run_tags=separate_run_connectors[connector_id],
                default_status=default_status,
            )
        )
    missing = sorted(set(separate_run_connectors) - found)
    if missing:
        log.warning(
            f"separate_run_connectors {missing} match no Fivetran connector; they get no sensor."
        )
    sensors.append(
        dg.AutomationConditionSensorDefinition(
            name="fivetran_automation_sensor",
            target=shared_target,
        )
    )
    return sensors


def _connection_setup_tests_schedule(
    schedule_cron_expression: str,
    excluded_connector_ids: set[str],
) -> dg.ScheduleDefinition:
    @dg.op
    def run_connection_setup_tests(context: dg.OpExecutionContext, fivetran: FivetranWorkspace):
        _execute_connection_setup_tests(context, fivetran, excluded_connector_ids)

    @dg.job
    def fivetran_connection_setup_tests():
        run_connection_setup_tests()

    return dg.ScheduleDefinition(
        job=fivetran_connection_setup_tests,
        cron_schedule=schedule_cron_expression,
    )


_MAX_ERROR_BODY_CHARS = 500
_TIMEOUT_TEST_TITLE = "Integration timeout"
_FAILED_TEST_STATUSES = ("FAILED", "JOB_FAILED")


def _only_timed_out(response) -> bool:
    if not response.ok:
        return False
    setup_tests = response.json().get("data", {}).get("setup_tests") or []
    failed_titles = {
        test.get("title") for test in setup_tests if test.get("status") in _FAILED_TEST_STATUSES
    }
    return failed_titles == {_TIMEOUT_TEST_TITLE}


def _execute_connection_setup_tests(
    context: dg.OpExecutionContext,
    workspace: FivetranWorkspace,
    excluded_connector_ids: set[str],
):
    data = workspace.get_or_fetch_workspace_data()
    client = workspace.get_client()
    body = json.dumps(
        {"trust_certificates": True, "trust_fingerprints": True},
    )

    def request_setup_tests(connector_id: str):
        return client._make_request(  # noqa: SLF001
            method="POST",
            endpoint=f"connections/{connector_id}/test",
            data=body,
        )

    failures = []
    for connector_id, connector in data.connectors_by_id.items():
        label = f"Connection {connector.name} ({connector_id})"
        if connector_id in excluded_connector_ids:
            context.log.info(f"{label} skipped: excluded")
            continue
        # One connector's request or parse error shouldn't hide the rest of the results.
        try:
            response = request_setup_tests(connector_id)
            # A failed test marks the connector broken in Fivetran until a later test passes.
            if _only_timed_out(response):
                context.log.info(f"{label} setup test timed out, retrying once")
                retry_response = request_setup_tests(connector_id)
                # A conflict has no test results, so keep the timeout to report it below.
                if retry_response.status_code != HTTPStatus.CONFLICT:
                    response = retry_response
            # 409 means a sync or setup test is already running on the connector.
            if response.status_code == HTTPStatus.CONFLICT:
                context.log.warning(f"{label} skipped: Fivetran returned 409 Conflict")
                continue
            if not response.ok:
                message = f"{label} request failed: HTTP {response.status_code} {response.text[:_MAX_ERROR_BODY_CHARS]}"
                context.log.error(message)
                failures.append(message)
                continue
            test_result = response.json()
        except Exception as e:
            message = f"{label} request failed: {type(e).__name__}: {e}"
            context.log.error(message)
            failures.append(message)
            continue

        if setup_tests := test_result.get("data", {}).get("setup_tests"):
            for test in setup_tests:
                test_name = test.get("title", "Unknown test")
                test_status = test.get("status", "Unknown")

                if test_status in _FAILED_TEST_STATUSES:
                    details = test["details"] if test.get("details") else ""
                    message = f"{label} setup test '{test_name}' {test_status}: {test.get('message', '')} {details}"
                    # Fivetran reschedules rate-limited connectors itself, so this isn't a setup problem.
                    if "rate limit" in test.get("message", "").lower():
                        context.log.warning(message)
                        continue
                    # Timeouts come from Fivetran's side and don't point to a setup problem.
                    if test_name == _TIMEOUT_TEST_TITLE:
                        context.log.warning(message)
                        continue
                    context.log.error(message)
                    failures.append(message)
                    continue

                context.log.info(f"{label} setup test '{test_name}': {test_status}")

    if failures:
        raise dg.Failure(f"{len(failures)} Fivetran setup test failure(s):\n" + "\n".join(failures))
