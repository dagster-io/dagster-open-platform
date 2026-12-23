import re
from functools import cache
from pathlib import Path
from typing import Any

import pytest
from dagster_open_platform.lib.sling.cloud_product_ingest import ProdDbReplicationsSlingTranslator
from dagster_open_platform.lib.sling.utils import build_sling_assets
from dagster_sling.asset_decorator import METADATA_KEY_REPLICATION_CONFIG

# The US and EU replications both load these files.
CLOUD_PRODUCT_CONFIGS = (
    Path(__file__).parents[1] / "dagster_open_platform/defs/sling/configs/cloud_product"
)

# Column names that usually hold credentials, which analytics doesn't need.
CREDENTIAL_NAME = re.compile(
    r"token(?!_id$)|secret|passw(or)?d|^pwd$|credential|jwt|authorization|cookie|bearer|webhook_?url"
    r"|(api|access|private|signing|encryption|ssh|client)_?key",
    re.IGNORECASE,
)

# The table a query reads from, which isn't a copied column.
SQL_TABLE_REFERENCE = re.compile(r"\b(from|join)\s+[\w.\"]+", re.IGNORECASE)

# Quoted values in an `in (...)` filter, such as event types, which aren't copied columns.
SQL_IN_LIST = re.compile(r"\bin\s*\(\s*'[^']*'(?:\s*,\s*'[^']*')*\s*\)", re.IGNORECASE)


@cache
def _replication_config(config_path: Path) -> dict[str, Any]:
    """The replication config that Sling runs with, as built from a config file."""
    assets, _ = build_sling_assets(
        name=config_path.stem,
        config_path=config_path,
        translator=ProdDbReplicationsSlingTranslator(),
    )
    return next(iter(assets.specs)).metadata[METADATA_KEY_REPLICATION_CONFIG]


def _select_names(config: dict[str, Any] | None) -> list[str]:
    """A stream or defaults config's `select` entries, whether written as a list or a string."""
    select = (config or {}).get("select")
    if select is None:
        return []
    entries = select.split(",") if isinstance(select, str) else select
    return [str(entry).strip() for entry in entries if str(entry).strip()]


def _copied_names(config: dict[str, Any] | None) -> list[str]:
    """Names a stream or defaults config lists in `select`, or uses in its `sql` query."""
    listed = [name for name in _select_names(config) if not name.startswith("-")]
    sql = (config or {}).get("sql")
    queried = (
        re.findall(r"\w+", SQL_TABLE_REFERENCE.sub(" ", SQL_IN_LIST.sub(" in ", sql)))
        if sql is not None
        else []
    )
    return listed + queried


def _query_columns(sql: str) -> list[str]:
    """Names of the columns a query's outer `select` returns, in order."""
    body = re.sub(r"--[^\n]*", "", sql).strip()
    body = re.sub(r"^select\s+", "", body, flags=re.IGNORECASE)
    items, depth, current = [], 0, ""
    for word in re.split(r"(\(|\)|,|\s+)", body):
        if depth == 0 and word.lower() == "from":
            break
        depth += {"(": 1, ")": -1}.get(word, 0)
        if word == "," and depth == 0:
            items.append(current)
            current = ""
        else:
            current += word
    items.append(current)
    return [re.split(r"\s+as\s+|\.", item.strip(), flags=re.IGNORECASE)[-1] for item in items]


# Some columns are left out on purpose. Check why before adding one here or to the config.
@pytest.mark.parametrize(
    ("stream", "columns"),
    [
        (
            "public.serverless_agents",
            [
                "id",
                "organization_id",
                "vpc_id",
                "cloudformation_stack_id",
                "status",
                "create_timestamp",
                "update_timestamp",
            ],
        ),
        (
            "public.session_tokens",
            [
                "id",
                "user_id",
                "organization_id",
                "oauth_provider",
                "expiry",
                "revoked",
                "revoked_by",
                "revoke_timestamp",
                "create_timestamp",
                "update_timestamp",
            ],
        ),
    ],
)
def test_sling_copies_only_listed_columns(stream: str, columns: list[str]) -> None:
    config = _replication_config(CLOUD_PRODUCT_CONFIGS / "main/low_volume.yaml")

    assert config["streams"][stream]["select"] == columns


# These queries copy only some of each stored policy, so they name their columns.
def test_alert_policies_queries_keep_only_notification_type() -> None:
    main, shard1 = (
        _replication_config(CLOUD_PRODUCT_CONFIGS / f"{shard}/high_volume.yaml")["streams"][
            "public.alert_policies"
        ]["sql"]
        for shard in ("main", "shard1")
    )

    assert main == shard1
    assert not re.search(r"(select|,)\s+(\w+\.)?\*", main, re.IGNORECASE)
    assert (
        "jsonb_build_object('__class__', parsed.policy -> 'notification_service' -> '__class__')"
        in main
    )


# Some columns are left out on purpose. Check why before adding one here or to the config.
ORGANIZATIONS_COLUMNS = [
    "id",
    "public_id",
    "name",
    "status",
    "status_changed_at",
    "region",
    "plan_type",
    "internal",
    "organization_metadata",
    "create_timestamp",
    "update_timestamp",
]


# Only the SAML marker that dbt reads is copied from the organization metadata.
def test_organizations_query_keeps_only_saml_marker() -> None:
    sql = _replication_config(CLOUD_PRODUCT_CONFIGS / "xregion/low_volume.yaml")["streams"][
        "public.organizations"
    ]["sql"]

    assert _query_columns(sql) == ORGANIZATIONS_COLUMNS
    assert "organization_settings" not in sql
    assert re.search(r"jsonb_build_object\(\s*'saml_metadata'", sql)


# These events can store credentials in their metadata, so it's never copied.
EVENT_TYPES_WITHOUT_METADATA = {
    "MODIFY_ALERT_POLICIES",
    "UPDATE_INTERNAL_ORGANIZATION_SETTINGS",
    "CREATE_CODE_LOCATION",
    "UPDATE_CODE_LOCATION",
}
AUDIT_LOG_EVENT_TYPES_MACRO = (
    Path(__file__).parents[1]
    / "dagster_open_platform_dbt/macros/audit_log_event_types_with_metadata.sql"
)
AUDIT_LOG_EVENT_TYPES_SOURCE = (
    Path(__file__).parents[3]
    / "dagster-cloud/python_modules/dagster-cloud-backend/dagster_cloud_backend"
    / "storage/host_cloud/cloud_storage/audit_log.py"
)


def _audit_log_event_types() -> set[str]:
    """Members of the backend's `AuditLogEventType` enum, read from its source."""
    source = AUDIT_LOG_EVENT_TYPES_SOURCE.read_text()
    body = source.split("class AuditLogEventType(Enum):", 1)[1]
    body = re.split(r"\n(?=\S)", body, maxsplit=1)[0]
    return set(re.findall(r"^\s+([A-Z_]+) = ", body, re.MULTILINE))


def test_audit_log_query_copies_metadata_only_for_listed_event_types() -> None:
    sql = _replication_config(CLOUD_PRODUCT_CONFIGS / "main/audit_log.yaml")["streams"][
        "public.audit_log"
    ]["sql"]
    sling_event_types = set(re.findall(r"'([A-Z_]+)'", sql))
    dbt_event_types = set(re.findall(r"'([A-Z_]+)'", AUDIT_LOG_EVENT_TYPES_MACRO.read_text()))

    assert "event_metadata" in _query_columns(sql)
    assert sling_event_types == dbt_event_types
    assert not EVENT_TYPES_WITHOUT_METADATA & sling_event_types
    # Every event type is either listed or left out on purpose, so a new one needs a decision.
    assert sling_event_types | EVENT_TYPES_WITHOUT_METADATA == _audit_log_event_types()


@pytest.mark.parametrize(
    "config_path",
    sorted(CLOUD_PRODUCT_CONFIGS.glob("*/*.yaml")),
    ids=lambda path: f"{path.parent.name}/{path.name}",
)
def test_sling_copies_no_credential_names(config_path: Path) -> None:
    config = _replication_config(config_path)
    copied = [("defaults", name) for name in _copied_names(config.get("defaults"))] + [
        (stream, name)
        for stream, stream_config in config["streams"].items()
        for name in _copied_names(stream_config)
    ]

    assert not [(where, name) for where, name in copied if CREDENTIAL_NAME.search(name)]


# A `select` of only `-name` exclusions, or one with `*`, copies every other column, new ones too.
@pytest.mark.parametrize(
    "config_path",
    sorted(CLOUD_PRODUCT_CONFIGS.glob("*/*.yaml")),
    ids=lambda path: f"{path.parent.name}/{path.name}",
)
def test_sling_selects_name_their_columns(config_path: Path) -> None:
    config = _replication_config(config_path)
    selects = {"defaults": _select_names(config.get("defaults"))} | {
        stream: _select_names(stream_config) for stream, stream_config in config["streams"].items()
    }

    assert not [
        where
        for where, select in selects.items()
        if "*" in select or (select and all(name.startswith("-") for name in select))
    ]


@pytest.mark.parametrize(
    ("config", "names"),
    [
        (None, []),
        ({"select": None}, []),
        ({"select": ["id", "-example_secret"]}, ["id", "-example_secret"]),
        ({"select": "-example_secret, -other"}, ["-example_secret", "-other"]),
        ({"select": "-example_secret,, -other,"}, ["-example_secret", "-other"]),
        ({"select": [" -example_secret ", 123]}, ["-example_secret", "123"]),
    ],
)
def test_select_names(config: dict[str, Any] | None, names: list[str]) -> None:
    assert _select_names(config) == names


@pytest.mark.parametrize(
    ("config", "names"),
    [
        (None, []),
        ({"select": None}, []),
        ({"select": ["id", "-example_secret"]}, ["id"]),
        ({"select": "id, example_secret"}, ["id", "example_secret"]),
        ({"sql": "select id, status from public.example_tokens"}, ["select", "id", "status"]),
        (
            {"sql": "select id from t where kind in ('CREATE_TOKEN', 'LOG_IN')"},
            ["select", "id", "where", "kind", "in"],
        ),
        (
            {"sql": "select metadata -> 'api_key' as info from t"},
            ["select", "metadata", "api_key", "as", "info"],
        ),
        (
            {"sql": "select id from example join example_secrets using (id)"},
            ["select", "id", "using", "id"],
        ),
    ],
)
def test_copied_names(config: dict[str, Any] | None, names: list[str]) -> None:
    assert _copied_names(config) == names


@pytest.mark.parametrize(
    ("name", "is_credential"),
    [
        ("auth_token", True),
        ("refreshToken", True),
        ("example_secret", True),
        ("password_hash", True),
        ("apiKey", True),
        ("access_key_id", True),
        ("jwt", True),
        ("authorization_header", True),
        ("session_cookie", True),
        ("slack_webhook_url", True),
        ("ssh_key", True),
        ("author_agent_token_id", False),
        ("oauth_provider", False),
        ("entry_key", False),
        ("asset_key", False),
        ("revoke_timestamp", False),
    ],
)
def test_credential_name(name: str, is_credential: bool) -> None:
    assert bool(CREDENTIAL_NAME.search(name)) == is_credential


@pytest.mark.parametrize(
    ("sql", "columns"),
    [
        ("select id, name from t", ["id", "name"]),
        ("select t.id, f(a, b) as c from t", ["id", "c"]),
        (
            "select\n  id, -- the key\n  case when x then 1 end as flag\nfrom t where y",
            ["id", "flag"],
        ),
        ("select id, (select 1 from u) as one from t", ["id", "one"]),
    ],
)
def test_query_columns(sql: str, columns: list[str]) -> None:
    assert _query_columns(sql) == columns
