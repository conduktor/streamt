"""Committed projects can be reviewed without executing the project or loading its environment."""

from pathlib import Path

import pytest
import yaml

from streamt.review import ReviewError
from streamt.review import snapshot as review
from streamt.review.snapshot import Snapshot, parse_snapshot

_MAIN = "stream_project.yml"
_PROJECT = b"project: {name: orders}\nruntime: {kafka: {bootstrap_servers: 'localhost:9092'}}\n"


def _parse(extra: bytes = b"", **files: bytes) -> Snapshot:
    result = parse_snapshot({_MAIN: _PROJECT + extra, **files})
    assert result is not None
    return result


def test_generated_starter_and_imported_topic(tmp_path: Path) -> None:
    from streamt.cli.commands.import_cmd import _serialize_strict_sources, _source_definition
    from streamt.discovery import DiscoveredSchema, DiscoveredTopic
    from streamt.templates import create_kafka_streams_starter

    create_kafka_streams_starter(
        tmp_path,
        name="orders",
        runner_image="sha256:" + "0" * 64,
        kafka="localhost:9092",
        kafka_internal="broker:19092",
        docker_network=None,
        initial_offset=None,
        dry_run=False,
        force=False,
    )
    files = {_MAIN: (tmp_path / _MAIN).read_bytes()}
    fresh = parse_snapshot(files)
    assert fresh is not None
    assert fresh.gaps == ()
    app = fresh.resources["exposure:fraud_app"]
    assert app.owner == "payments-team"
    assert app.dependencies == ("model:eligible_orders",)
    assert app.fields["consumes"] == [{"ref": "eligible_orders"}]
    assert fresh.resources["model:eligible_orders"].dependencies == ("model:raw_orders",)

    data = yaml.safe_load(files[_MAIN])
    raw = data["models"].pop(0)
    data["models"][0]["sql"] = data["models"][0]["sql"].replace(
        'ref("raw_orders")', 'source("raw_orders")'
    )
    imported = DiscoveredTopic(
        source={"name": "raw_orders", "columns": raw["columns"]},
        topic=raw["topic"]["name"],
        partitions=1,
        replication_factor=1,
        schema=DiscoveredSchema("raw-orders-value", 2, 5, "json"),
    )
    files[_MAIN] = yaml.safe_dump(data).encode()
    files["sources/imported.kafka.yml"] = _serialize_strict_sources(
        [_source_definition(imported)]
    ).encode()
    existing = parse_snapshot(files)
    assert existing is not None
    source = existing.resources["source:raw_orders"]
    assert source.fields["ownership"] == {"mode": "external"}
    assert source.fields["columns"] == raw["columns"]
    assert existing.resources["model:eligible_orders"].dependencies == ("source:raw_orders",)
    assert existing.resources["exposure:fraud_app"] == app


def test_paths_and_mapping_order_do_not_define_identity() -> None:
    before = _parse(b"models: [{name: raw, description: orders}]\n")
    after = _parse(**{"models/new file.yaml": b"models: [{description: orders, name: raw}]"})
    assert before == after
    assert parse_snapshot({"stream_project.yaml": _PROJECT}) == _parse()
    assert parse_snapshot({"models/model.yml": b"models: []"}) is None


def test_application_producers_consumers_dependencies_and_contracts() -> None:
    graph = _parse(
        b"""
sources: [{name: inbox, topic: input, schema: {fields: [{name: id, type: STRING}]}}]
models:
  - name: cleaned
    contract:
      columns: [{name: id, type: STRING, nullable: false}]
  - {name: sink, from: cleaned}
""",
        **{
            "exposures/stream.yaml": b"""
exposures:
  - name: pipeline
    type: application
    consumes: [{source: inbox}]
    produces: [{ref: cleaned}]
    depends_on: [{ref: missing}]
    owners: [{name: ops-team}]
"""
        },
    )
    assert graph.resources["source:inbox"].fields["columns"] == [{"name": "id", "type": "STRING"}]
    app = graph.resources["exposure:pipeline"]
    assert app.dependencies == ("model:missing", "source:inbox")
    assert app.owner == "ops-team"
    assert app.fields["produces"] == [{"ref": "cleaned"}]
    assert graph.resources["model:cleaned"].dependencies == ("exposure:pipeline",)
    assert graph.resources["model:cleaned"].fields["columns"] == [
        {"name": "id", "type": "STRING", "required": True}
    ]
    assert graph.resources["model:sink"].dependencies == ("model:cleaned",)
    assert graph.gaps == ()


def test_sql_literal_references_ignore_comments_and_strings() -> None:
    result = _parse(b"""
models:
  - name: result
    sql: |
      -- {{ ref("ignore_line") }}
      SELECT 'it''s {{ ref("ignore_string") }}' AS id
      FROM /* {{ ref('ignore_block') }} */ {{ source('input') }}
      JOIN {{ ref( "middle" ) }} AS m ON m.id = id
      JOIN {{ ref("middle") }} AS n ON n.id = id
      {# {{ ref('ignore_jinja') }} #}
""")
    assert result.resources["model:result"].dependencies == ("model:middle", "source:input")
    assert result.gaps == ()


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT * FROM {{ ref(params.name) }}",
        "SELECT * FROM {{ ref('a', 'b') }}",
        "SELECT * FROM {{ source('x') ",
        "SELECT * FROM {{ helper() }}",
        "{% if condition %} SELECT * FROM {{ ref('maybe') }} {% endif %}",
        "SELECT * FROM raw_physical_table",
    ],
)
def test_dynamic_sql_is_unknown_without_fabricating_edges(sql: str) -> None:
    result = _parse(yaml.safe_dump({"models": [{"name": "view", "sql": sql}]}).encode())
    assert result.gaps == ("opaque_sql",)
    assert result.resources["model:view"].dependencies == ()


def test_templates_never_run_and_changes_to_includes_are_visible(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("jinja2.Environment.get_template", _forbidden)
    monkeypatch.setattr("jinja2.Template.render", _forbidden)
    files = {"macros/report.sql.j2": b"{% include params.fragment %} {{ fail() }}"}
    model = b"models: [{name: report, macro: report, params: {fragment: x.sql}}]"
    before = _parse(model, **files, **{"macros/x.sql": b"SELECT 1"})
    after = _parse(model, **files, **{"macros/x.sql": b"SELECT 2"})
    assert before.gaps == ("opaque_macro",)
    assert before.resources["model:report"] != after.resources["model:report"]
    assert _parse(model).gaps == ("missing_macro", "opaque_macro")


def _forbidden(*_args: object, **_kwargs: object) -> None:
    raise AssertionError("Git review invoked an execution-only path")


def test_selects_only_committed_environment_without_ambient_access(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("STREAMT_ENV", "ignored")
    monkeypatch.setenv("STREAMT_STRICT_SSL", "1")
    monkeypatch.setenv("BROKERS", "ambient-canary")
    monkeypatch.setattr(
        "streamt.core.environment.EnvironmentManager.resolve_environment", _forbidden
    )
    monkeypatch.setattr("streamt.core.parser.ProjectParser.parse", _forbidden)
    monkeypatch.setattr("streamt.core.runtime.RuntimeConfig.model_validate", _forbidden)
    files = {
        _MAIN: _PROJECT + b"deployment_state: {backend: local}\n",
        ".env": b"BROKERS=dotenv-canary",
        "environments/ignored.yml": b"invalid: [",
        "environments/prod.yaml": b"""
environment: {name: prod, protected: true}
safety: {require_remote_state: true}
deployment_state:
  backend: postgres
  namespace: live
  postgres: {dsn_env: ADMIN}
runtime:
  kafka: {bootstrap_servers: '${BROKERS}', ssl_ca_location: /missing/canary.crt}
  schema_registry: {url: '${REGISTRY_URL}'}
""",
    }
    with pytest.raises(ReviewError, match="--env"):
        parse_snapshot(files)
    result = parse_snapshot(files, "prod")
    assert result is not None
    fields = result.resources["project:orders"].fields
    assert fields["runtime"] == {
        "kafka": {"bootstrap_servers": "${BROKERS}", "ssl_ca_location": "/missing/canary.crt"},
        "schema_registry": {"url": "${REGISTRY_URL}"},
    }
    assert fields["deployment_state"] == {
        "backend": "postgres",
        "namespace": "live",
        "postgres": {"dsn_env": "ADMIN"},
    }
    assert result.gaps == ("symbolic_environment",)
    monkeypatch.setenv("BROKERS", "another-canary")
    del files[".env"]
    assert parse_snapshot(files, "prod") == result


@pytest.mark.parametrize(
    ("environment", "files"),
    [
        ("prod", {}),
        ("../prod", {"environments/prod.yml": _PROJECT}),
        ("prod", {"environments/prod.yaml": b"environment: {name: wrong}"}),
        ("prod", {"environments/prod.yml": _PROJECT, "environments/prod.yaml": _PROJECT}),
        (
            "prod",
            {
                "environments/prod.yml": b"runtime: {kafka: {bootstrap_servers: x}}\nsafety: {typo: true}"
            },
        ),
    ],
)
def test_no_environment_fallback(environment: str, files: dict[str, bytes]) -> None:
    with pytest.raises(ReviewError, match="environment"):
        parse_snapshot({_MAIN: _PROJECT, **files}, environment)


@pytest.mark.parametrize(
    "owner",
    ["https://alice:canary@host", "password=canary", "Bearer canary", "${TEAM:-canary}"],
)
def test_no_secrets_in_repr_or_owner(owner: str) -> None:
    result = _parse(
        b"""
models:
  - name: private
    owner: OWNER
    sql: select 'canary' from {{ ref("raw") }}
""".replace(b"OWNER", owner.encode())
    )
    assert "canary" not in repr(result)
    assert result.resources["model:private"].owner is None
    assert result.gaps == ("redacted_owner",)


@pytest.mark.parametrize(
    "bad",
    [
        b"project: {name: canary}\n",
        b"models: [{name: raw, name: canary}]",
        b"models: [{name: raw, bogus: canary}]",
        b"models: [{name: raw, topic: {bogus: canary}}]",
        b"sources: [{name: raw, topic: raw, bogus: canary}]",
        b"sources: [{name: raw, topic: raw, schema: {bogus: canary}}]",
        b"apiVersion: canary",
        b"models: [{name: raw}, {name: raw}]",
        b"models: [{name: raw}]\nsources: [{name: raw, topic: inbox}]",
        b"models: [{name: raw, columns: [{name: id}, {name: id}]}]",
        b"models: [{name: raw, contract: {columns: [{name: id}, {name: id}]}}]",
        b"exposures: [{name: app, type: application, consumes: [{ref: a, source: b}]}]",
        b"models: [{name: a, from: b}, {name: b, from: a}]",
        b"models: [[canary]",
        b"models: !!python/object/apply:canary []",
        b"models: &canary [*canary]",
        b"models: [*canary]",
        b"models: [{name: canary, 1: 2}]",
        b"models: [{name: 'https://user:canary@host'}]",
        b"models: [{name: '\x1b[31mcanary'}]",
        b"models: [{name: canary, topic: {config: {timeout: .inf}}}]",
        b"models: [" + b"[" * 50 + b"canary" + b"]" * 51,
        b"---\ncanary",
        b"\xffcanary",
    ],
)
def test_malformed_declarations_fail_closed_and_redact_diagnostics(bad: bytes) -> None:
    with pytest.raises(ReviewError) as exc:
        _parse(bad)
    assert "canary" not in str(exc.value)


@pytest.mark.parametrize(
    "files",
    [
        {_MAIN: b""},
        {_MAIN: _PROJECT, "stream_project.yaml": _PROJECT},
        {_MAIN: _PROJECT, "models/unknown.yml": b"sources: []"},
        {_MAIN: b"project: {name: p}\nruntime: {kafka: {bootstrap_servers: x, typo: x}}"},
        {_MAIN: b"project: {name: p}"},
        {
            _MAIN: _PROJECT,
            "models/sub.yml": b"models: [{name: x}]",
            "models/sub.yaml": b"models: [{name: x}]",
        },
    ],
)
def test_invalid_projects_are_not_absence(files: dict[str, bytes]) -> None:
    with pytest.raises(ReviewError):
        parse_snapshot(files)


@pytest.mark.parametrize(
    "limit",
    ["_MAX_FILE_BYTES", "_MAX_BYTES", "_MAX_FILES", "_MAX_NODES", "_MAX_RESOURCES", "_MAX_EDGES"],
)
def test_review_limits_fail_closed(limit: str, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(review, limit, 1)
    with pytest.raises(ReviewError, match="limit"):
        _parse(**{"models/a.yml": b"models: [{name: result, from: [{ref: raw}, {ref: context}]}]"})


def test_review_does_not_inherit_registered_yaml_constructors(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setitem(yaml.SafeLoader.yaml_constructors, "tag:yaml.org,2002:str", _forbidden)
    assert _parse().project == "orders"


@pytest.mark.parametrize("expr", ["{{ business_rule() }}", "'{{ business_rule() }}'"])
def test_unknown_sql_preserves_literal_edges_and_indirect_template_changes(expr: str) -> None:
    sql = "select " + expr + ' from {{ ref("known") }}'
    query = yaml.safe_dump({"models": [{"name": "result", "sql": sql}]}).encode()
    before = _parse(query, **{"macros/rule.sql.j2": b"100"})
    after = _parse(query, **{"macros/rule.sql.j2": b"200"})
    assert before.resources["model:result"].dependencies == ("model:known",)
    assert before.gaps == ("opaque_sql",)
    assert before != after


def test_conditional_template_changes_are_not_silently_ignored() -> None:
    query = b"""
models:
  - name: result
    sql: |
      {% include 'rule.sql.j2' %}
      select * from {{ ref("maybe") }}
"""
    before = _parse(query, **{"macros/rule.sql.j2": b"100"})
    after = _parse(query, **{"macros/rule.sql.j2": b"200"})
    assert before.gaps == ("opaque_sql",)
    assert before.resources["model:result"] != after.resources["model:result"]


def test_limits_count_expanded_macro_comparisons_and_missing_outputs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(review, "_MAX_BYTES", 500)
    macros = {"macros/report.sql.j2": b" " * 300}
    with pytest.raises(ReviewError, match="macro inputs"):
        _parse(b"models: [{name: a, macro: report}, {name: b, macro: report}]", **macros)
    monkeypatch.setattr(review, "_MAX_EDGES", 1)
    with pytest.raises(ReviewError, match="dependency limit"):
        _parse(b"exposures: [{name: a, type: application, produces: [{ref: b}, {ref: c}]}]")
