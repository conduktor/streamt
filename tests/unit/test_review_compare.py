"""Logical identity, reference paths and contract evidence across committed trees."""

import json
from dataclasses import asdict

import pytest

from streamt.review import ReviewError
from streamt.review import compare as comparison
from streamt.review.compare import compare
from streamt.review.snapshot import Snapshot, parse_snapshot

_PROJECT = """project: {name: orders}
runtime: {kafka: {bootstrap_servers: "localhost:9092"}}
"""
_PIPELINE = """
sources:
  - name: incoming
    topic: incoming.v1
    ownership: {mode: external}
    columns: [{name: id, type: STRING}]
models:
  - name: paid
    sql: SELECT id FROM {{ source("incoming") }} WHERE total >= 100
  - name: output
    sql: SELECT id FROM {{ ref("paid") }}
    columns: [{name: id, type: STRING, required: true}]
exposures:
  - name: fraud
    type: application
    owner: payments-team
    consumes: [{ref: output}]
    columns: [{name: id, type: VARCHAR}]
"""


def _project(yaml: str = _PIPELINE, **extra: bytes) -> Snapshot:
    result = parse_snapshot({"stream_project.yml": (_PROJECT + yaml).encode(), **extra})
    assert result
    return result


def test_unchanged_contract_still_propagates_sql_to_consumer() -> None:
    report = compare(_project(), _project(_PIPELINE.replace(">= 100", "> 100")))
    assert len(report.changes) == 1
    assert report.changes[0].fields == ("sql",)
    assert report.changes[0].reasons == ("transformation",)
    assert report.breakages == []
    assert report.coverage_gaps == []
    assert len(report.impacts) == 4
    apps = [p for p in report.impacts if p.resource == "exposure:fraud"]
    assert {p.side for p in apps} == {"base", "head"}
    assert all(p.path == ("model:paid", "model:output", "exposure:fraud") for p in apps)
    assert {p.owner for p in apps} == {"payments-team"}
    assert {p.conclusion for p in apps} == {"potential_impact"}


@pytest.mark.parametrize(
    ("change", "reason"),
    [
        ("name: replacement, type: STRING", "missing_column"),
        ("name: id, type: BIGINT", "column_type_mismatch"),
    ],
)
def test_contract_breaks_are_distinct_from_existing_and_fixed(change: str, reason: str) -> None:
    old = _project()
    new = _project(_PIPELINE.replace("name: id, type: STRING, required: true", change))
    (breaking,) = compare(old, new).breakages
    assert breaking.status == "new"
    assert breaking.issue.reason == reason
    assert breaking.issue.column == "id"
    assert breaking.issue.resource == "exposure:fraud"
    assert compare(new, new).breakages[0].status == "existing"
    assert compare(new, old).breakages[0].status == "resolved"


def test_removed_reference_keeps_causal_path_and_detects_orphan() -> None:
    result = compare(
        _project(), _project(_PIPELINE.replace("  - name: output", "  - name: renamed"))
    )
    assert [(c.resource, c.action) for c in result.changes] == [
        ("model:output", "removed"),
        ("model:renamed", "added"),
    ]
    assert [i.side for i in result.impacts if i.resource == "exposure:fraud"] == ["base"]
    assert result.breakages[0].issue.reason == "missing_reference"
    assert result.breakages[0].issue.dependency == "model:output"


def test_missing_produced_output_is_a_broken_declaration() -> None:
    new = _project(_PIPELINE + "    produces: [{ref: missing}]\n")
    assert compare(_project(), new).breakages[0].issue.reason == "missing_output"


def test_untyped_producer_and_nullable_changes_do_not_invent_consumer_requirements() -> None:
    new = _project(_PIPELINE.replace("    columns: [{name: id, type: STRING, required: true}]", ""))
    report = compare(_project(), new)
    assert report.breakages == []
    assert "head unknown_schema model:output" in report.coverage_gaps
    report = compare(_project(), _project(_PIPELINE.replace("required: true", "required: false")))
    assert report.breakages == []
    assert "requiredness" in report.changes[0].reasons


def test_independent_graphs_allow_reversed_edges_and_path_truncation(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def pipeline(a: str, b: str) -> Snapshot:
        return _project(f"models: [{{name: {a}}}, {{name: {b}, from: {a}}}]")

    review = compare(pipeline("a", "b"), pipeline("b", "a"))
    assert {effect.path for effect in review.impacts} == {
        ("model:a", "model:b"),
        ("model:b", "model:a"),
    }
    monkeypatch.setattr(comparison, "MAX_IMPACTS", 1)
    limited = compare(pipeline("a", "b"), pipeline("b", "a"))
    assert "head impact_paths_truncated" in limited.coverage_gaps


def test_metadata_does_not_propagate_and_file_move_is_invisible() -> None:
    report = compare(_project(), _project(_PIPELINE.replace("payments-team", "billing-team")))
    assert report.changes[0].conclusion == "information"
    assert not report.impacts
    one = _project("", **{"models/one.yml": b"models: [{name: orders}]"})
    two = _project("", **{"models/two.yml": b"models: [{name: orders}]"})
    assert not compare(one, two).changes


def test_project_lifecycle_is_separate_from_missing_inputs() -> None:
    with pytest.raises(ReviewError, match="either commit"):
        compare(None, None)
    assert {c.action for c in compare(None, _project()).changes} == {"added"}
    assert {i.side for i in compare(_project(), None).impacts} == {"base"}


def test_physical_identity_external_ownership_and_credentials_are_markers_only() -> None:
    old = _project()
    new = _project(_PIPELINE.replace("incoming.v1", "canary.v2").replace("external", "managed"))
    result = compare(old, new)
    assert set(result.changes[0].reasons) == {"physical_identity", "topic", "ownership"}
    assert "canary" not in json.dumps(asdict(result))
    data = {"stream_project.yml": (_PROJECT + _PIPELINE).encode()}
    before = parse_snapshot(data)
    after = parse_snapshot(
        {
            "stream_project.yml": data["stream_project.yml"].replace(
                b"localhost:9092", b"private-canary:1234"
            )
        }
    )
    report = compare(before, after)
    assert report.changes[0].reasons == ("runtime",)
    assert "canary" not in json.dumps(asdict(report))


def test_macros_are_compared_without_rendering() -> None:
    model = "models: [{name: first, macro: enrich}, {name: second, from: first}]"
    old = _project(model, **{"macros/enrich.sql.j2": b"{{ trap() }}"})
    new = _project(model, **{"macros/enrich.sql.j2": b"{{ secret() }}"})
    result = compare(old, new)
    assert "macro" in result.changes[0].reasons
    assert "head opaque_macro" in result.coverage_gaps
    assert result.impacts[0].resource == "model:second"
    assert "secret" not in json.dumps(asdict(result))


def test_deleted_test_updates_selection_and_an_empty_test_does_not_cover_a_model() -> None:
    test = """
tests:
- name: check_id
  model: paid
  type: schema
  assertions: [{not_null: {columns: [id]}}]
"""
    old = _project(_PIPELINE + test)
    result = compare(old, _project())
    assert result.selection.untested_models == ["model:paid"]
    assert not result.selection.tests
    assert result.changes[0].resource == "test:check_id"
    empty = _project(_PIPELINE + test.replace("[{not_null: {columns: [id]}}]", "[]"))
    assert compare(old, empty).selection.untested_models == ["model:paid"]
    unknown = _project(_PIPELINE + test.replace("model: paid", "model: missing"))
    assert compare(old, unknown).breakages[0].issue.resource == "test:check_id"


def test_selection_is_complete_even_if_path_listing_is_truncated(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(comparison, "MAX_IMPACTS", 1)
    result = compare(_project(), _project(_PIPELINE.replace(">= 100", "> 100")))
    assert "base impact_paths_truncated" in result.coverage_gaps
    assert result.selection.owners == {"payments-team": ["exposure:fraud"]}


def test_all_named_owners_and_previous_owners_are_routed_without_printing_free_text() -> None:
    new = _project(
        _PIPELINE.replace("owner: payments-team", "owners: [{name: risk}, {name: finance}]")
    )
    result = compare(_project(), new)
    assert set(result.selection.owners) == {"payments-team", "risk", "finance"}
    hidden = _project(_PIPELINE.replace("owner: payments-team", "owner: Risk Team"))
    result = compare(new, hidden)
    assert not result.selection.unowned_applications
    assert "head redacted_owner" in result.coverage_gaps
    assert "Risk Team" not in json.dumps(asdict(result))


@pytest.mark.parametrize("kind", ["sample", "schema"])
def test_empty_column_list_does_not_cover_an_affected_model(kind: str) -> None:
    new = _project(
        _PIPELINE
        + """
tests:
  - name: empty_columns
    model: paid
    type: KIND
    assertions: [{not_null: {columns: []}}]
""".replace("KIND", kind)
    )
    selection = compare(_project(), new).selection
    assert selection.untested_models == ["model:paid"]
    assert not selection.tests


def test_schema_assertion_about_a_removed_column_is_a_declared_breakage() -> None:
    old = _PIPELINE + """
tests:
  - name: id_present
    model: incoming
    type: schema
    assertions: [{not_null: {columns: [id]}}]
"""
    new = old.replace("name: id, type: STRING", "name: renamed, type: STRING", 1)
    (issue,) = compare(_project(old), _project(new)).breakages
    assert issue.issue.reason == "missing_test_column"
    assert issue.issue.column == "id"
    assert issue.issue.resource == "test:id_present"
