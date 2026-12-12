"""Test data generation for the fixed Java plan, independently from local JDK availability."""

import json
from pathlib import Path

import pytest

from streamt.compiler.kafka_streams import compile_plan
from streamt.review import ReviewError
from streamt.review.replay import _fixtures, _plan, probes, replay
from streamt.review.snapshot import parse_snapshot

_DOC = """
project: {name: orders}
runtime: {kafka: {bootstrap_servers: "localhost:9092"}}
sources:
  - name: source_data
    topic: external
    schema:
      format: json
      fields: [{name: id, type: STRING, required: true}, {name: amount, type: BIGINT}]
models:
  - name: filtered
    materialized: topic
    executor: kafka_streams
    sql: |
      SELECT id FROM {{ source('source_data') }} WHERE amount >= 100
"""


def _input(document: str):
    return parse_snapshot({"stream_project.yml": document.encode()})


def test_source_schema_fields_and_projection_are_compiled() -> None:
    plan = _plan(_input(_DOC), "filtered")
    assert plan["schema"] == {
        "amount": {"type": "BIGINT", "nullable": True},
        "id": {"type": "STRING", "nullable": False},
    }
    assert plan["projection"] == [{"column": "id", "as": "id"}]


@pytest.mark.parametrize("kind", ["BIGINT", "STRING", "BOOLEAN"])
def test_same_type_column_swaps_have_distinguishable_inputs(kind: str) -> None:
    def plan(column: str):
        return compile_plan(
            f"SELECT {column} AS k FROM records",
            {name: {"type": kind, "nullable": False} for name in ("gross", "net")},
            "records",
            "input",
            "output",
        )

    rows = [json.loads(r) for r in probes(plan("gross"), plan("net"))]
    assert any(row["gross"] != row["net"] for row in rows)


@pytest.mark.parametrize("value", [-(2**63), -5, 0, 100, 2**63 - 1])
def test_boundary_values_are_reached_despite_other_criteria(value: int) -> None:
    old = _plan(_input(_DOC.replace(">= 100", f">= {value} AND id = 'active'")), "filtered")
    new = _plan(_input(_DOC.replace(">= 100", f"> {value} AND id = 'active'")), "filtered")
    rows = [json.loads(r) for r in probes(old, new)]
    assert {"amount": value, "id": "active"} in rows
    assert {"amount": None, "id": "active"} in rows
    assert all(-(2**63) <= r["amount"] < 2**63 for r in rows if r["amount"] is not None)
    assert len(rows) == len({json.dumps(r) for r in rows})


@pytest.mark.parametrize(
    "bad",
    [
        "SELECT id FROM {{ source('source_data') }} WHERE amount > 'canary",
        "SELECT id FROM {{ source('source_data') }}; SHOW 'canary'",
        "SELECT id FROM {{ source('source_data') }} WHERE id = '{{ canary() }}'",
        "SHOW {{ source('source_data') }} 'canary'",
        "SELECT id FROM {{ source('source_data') }} LIMIT 1",
    ],
)
def test_malformed_or_unsupported_replay_never_leaks_sql(bad: str, tmp_path: Path, caplog) -> None:
    new = _input(_DOC.split("      SELECT")[0] + "      " + bad)
    with pytest.raises(ReviewError) as exc:
        replay(_input(_DOC), new, "filtered", tmp_path, None)
    assert "canary" not in str(exc.value)
    assert "canary" not in caplog.text


@pytest.mark.parametrize("bad", [b"", b"{}\n\n", b"{}\r{}", b"{}\n" * 1001, b"x" * (2**20 + 1)])
def test_invalid_fixtures_fail_explicitly(tmp_path: Path, bad: bytes) -> None:
    path = tmp_path / "data.jsonl"
    path.write_bytes(bad)
    with pytest.raises(ReviewError, match="JSONL"):
        _fixtures(path)


def test_input_mismatch_is_explicit_and_runner_is_opt_in(tmp_path: Path) -> None:
    current = _input(_DOC)
    different = _input(_DOC.replace("required: true", "required: false"))
    with pytest.raises(ReviewError, match="identical input"):
        replay(current, different, "filtered", tmp_path, None)
    with pytest.raises(ReviewError, match="runner target"):
        replay(current, current, "filtered", tmp_path, None)
