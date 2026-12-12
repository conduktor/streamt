"""Opt-in local execution of literal Kafka Streams filters on bounded JSONL fixtures."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from dataclasses import dataclass
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import cast

from sqlglot.errors import SqlglotError

from streamt.compiler.kafka_streams import FieldSchema, compile_plan, output_schema, validate_schema
from streamt.review import ReviewError
from streamt.review.snapshot import Snapshot

_LIMIT = 1024 * 1024
_INPUT = re.compile(r"""\{\{\s*(ref|source)\s*\(\s*(["'])([\w.-]+)\2\s*\)\s*\}\}""")
Predicate = dict[str, str | int | bool]
_OUTCOMES = {"added", "removed", "changed", "retained", "excluded"}
Plan = dict[str, object]


@dataclass(frozen=True)
class Results:
    total: int
    emitted_before: int
    emitted_after: int
    added: list[int]
    removed: list[int]
    changed: list[int]

    @property
    def differs(self) -> bool:
        return bool(self.added or self.removed or self.changed)


@dataclass(frozen=True)
class Replay:
    model: str
    output_schema_changed: bool
    fixtures: Results
    generated: Results
    boundary_examples: list[str]


def _schema(columns: object) -> dict[str, FieldSchema]:
    if not isinstance(columns, list) or not columns or len(columns) > 64:
        raise ReviewError("Replay requires 1-64 explicit raw JSON columns.")
    schema = {}
    for column in columns:
        if column.get("proctime") or column["name"] in schema:
            raise ReviewError("Replay cannot use generated or duplicate columns.")
        schema[column["name"]] = {
            "type": column["type"],
            "nullable": not column.get("required", False),
        }
    return validate_schema(schema)


def _plan(snapshot: Snapshot | None, name: str) -> Plan:
    model = snapshot.resources.get(f"model:{name}") if snapshot else None
    if not snapshot or not model or model.fields.get("executor") != "kafka_streams":
        raise ReviewError("Select a Kafka Streams SQL model present in both commits.")
    sql = model.fields.get("sql")
    if not isinstance(sql, str) or len(sql) > 8192:
        raise ReviewError("Replay needs one SQL statement of at most 8192 characters.")
    inputs = list(_INPUT.finditer(sql))
    if len(inputs) != 1:
        raise ReviewError("Replay requires exactly one literal source() or ref() input.")
    kind, _, logical = inputs[0].groups()
    key = ("model:" if kind == "ref" else "source:") + logical
    source = snapshot.resources.get(key)
    if source is None or key not in model.dependencies:
        raise ReviewError("Cannot resolve the selected model's declared input.")
    framing = source.fields.get("schema")
    if framing is not None and (
        not isinstance(framing, dict)
        or framing.get("format") != "json"
        or any(k in framing for k in ("registry", "subject", "definition"))
    ):
        raise ReviewError("Replay supports raw JSON inputs with directly declared columns.")
    # Physical topics do not participate in Plan.transform. Never interpolate
    # committed runtime settings, arbitrary templates, or project credentials.
    literal = _INPUT.sub("streamt_input", sql)
    if any(token in literal for token in ("{{", "{%", "{#", "${")):
        raise ReviewError("Dynamic templates cannot be replayed.")
    # SQLGlot can log the full text when falling back to command parsing.
    if not re.match(r"(?i)^\s*select\s", literal) or ";" in literal.rstrip().removesuffix(";"):
        raise ReviewError("Replay accepts only a single SELECT statement.")
    schema = _schema(source.fields.get("columns"))
    if isinstance(framing, dict) and "fields" in framing and _schema(framing["fields"]) != schema:
        raise ReviewError("Declared columns disagree with schema.fields.")
    plan = compile_plan(literal, schema, "streamt_input", "input", "output")
    if model.fields.get("columns") and _schema(model.fields.get("columns")) != output_schema(plan):
        raise ReviewError("Declared output does not match the selected projection.")
    return plan


def _candidates(field: FieldSchema, predicates: list[Predicate]) -> list[object]:
    values: list[object] = [None] if field["nullable"] else []
    if field["type"] == "BOOLEAN":
        values.extend((True, False))
    elif field["type"] == "STRING":
        literals = {p["value"] for p in predicates if "value" in p}
        values.extend(sorted(literals))
        values.append(next(str(i) for i in range(len(literals) + 1) if str(i) not in literals))
    else:
        values.append(0)
        for p in predicates:
            if "value" in p:
                n = cast(int, p["value"])
                values.extend(v for v in (n - 1, n, n + 1) if -(2**63) <= v < 2**63)
    return list(dict.fromkeys(values))


def _matches(candidate: object, predicate: Predicate) -> bool:
    # Used only to choose seed data. Java decides every reported outcome.
    op = predicate["op"]
    if op == "is_null":
        return candidate is None
    if op == "not_null":
        return candidate is not None
    if candidate is None:
        return False
    value = predicate["value"]
    if op in ("eq", "ne"):
        return (candidate == value) == (op == "eq")
    assert isinstance(candidate, int)
    assert isinstance(value, int)
    return {
        "ge": candidate >= value,
        "le": candidate <= value,
        "gt": candidate > value,
        "lt": candidate < value,
    }[str(op)]


def probes(old: Plan, new: Plan) -> list[bytes]:
    """Vary one field at a time around a satisfying example for each conjunction."""
    schema = cast(dict[str, FieldSchema], old["schema"])
    if schema != new["schema"]:
        raise ReviewError("Comparison requires identical input schemas in both commits.")
    sides = [cast(list[Predicate], p["predicates"]) for p in (old, new)]
    if sum(map(len, sides)) > 64:
        raise ReviewError("Too many predicates for replay (64 combined maximum).")
    candidates = {
        key: _candidates(field, [p for group in sides for p in group if p["column"] == key])
        for key, field in sorted(schema.items())
    }
    # Distinguish required columns of the same type when the projection changes.
    if old["projection"] != new["projection"]:
        for key, field in schema.items():
            if field["type"] == "STRING":
                candidates[key].extend(["0", "1"])
            elif field["type"] == "BIGINT":
                candidates[key].extend([0, 1])
    rows: dict[bytes, None] = {}
    for group in sides:
        seed = {
            key: next(
                (v for v in values if all(_matches(v, p) for p in group if p["column"] == key)),
                values[0],
            )
            for key, values in candidates.items()
        }
        for key, values in candidates.items():
            for value in values:
                record = json.dumps({**seed, key: value}, separators=(",", ":")).encode()
                rows[record] = None
    if sum(map(len, rows)) > _LIMIT:
        raise ReviewError("Generated boundary cases exceed 1 MiB.")
    return list(rows)


def _boundary_examples(old: Plan, new: Plan, rows: list[bytes], outcomes: list[str]) -> list[str]:
    """Give reviewers a reproducible witness without exposing literal values."""
    examples: dict[tuple[str, str, str], str] = {}
    for index, (row, outcome) in enumerate(zip(rows, outcomes, strict=True), 1):
        if outcome not in {"removed", "added"}:
            continue
        record = json.loads(row)
        side, passed, rejected = ("base", old, new) if outcome == "removed" else ("head", new, old)
        for predicate in cast(list[Predicate], rejected["predicates"]):
            key = str(predicate["column"])
            value = record[key]
            if _matches(value, predicate):
                continue
            if value is None:
                detail = "is null"
            elif value == predicate.get("value"):
                detail = (
                    "equals the head threshold"
                    if outcome == "removed"
                    else "equals the base threshold"
                )
            elif any(
                p["column"] == key and p.get("value") == value
                for p in cast(list[Predicate], passed["predicates"])
            ):
                detail = f"equals a {side} filter literal"
            else:
                continue
            examples.setdefault(
                (outcome, key, detail), f"case {index} {outcome} when {key} {detail}"
            )
    return list(examples.values())


def _fixtures(path: Path | None) -> list[bytes]:
    if path is None:
        return []
    if not path.is_file() or path.is_symlink():
        raise ReviewError("Supply a regular JSONL file for replay.")
    with path.open("rb") as stream:
        raw = stream.read(_LIMIT + 1)
    rows = raw.decode().replace("\r\n", "\n").removesuffix("\n").split("\n")
    if len(raw) > _LIMIT or len(rows) > 1000 or any(not r.strip() or "\r" in r for r in rows):
        raise ReviewError("Supply 1-1000 nonblank JSONL lines, at most 1 MiB total.")
    return [row.encode() for row in rows]


def run_java(target: Path, old: Plan, new: Plan, rows: list[bytes]) -> list[str]:
    """The explicitly selected target is executable code. Never discover it in the project."""
    java = shutil.which("java")
    target = target.resolve()
    if (
        not java
        or not (target / "classes/dev/streamt/kstreams/Plan.class").is_file()
        or not (target / "lib").is_dir()
        or os.pathsep in str(target)
    ):
        raise ReviewError("Replay needs a JDK 17+ and a trusted, built runner target directory.")
    command = [
        java,
        "-Xmx128m",
        "-cp",
        os.pathsep.join(map(str, (target / "classes", target / "lib/*"))),
        str(Path(__file__).resolve().with_name("Compare.java")),
    ]
    payload = b"\n".join([json.dumps(old).encode(), json.dumps(new).encode(), *rows]) + b"\n"
    with TemporaryDirectory() as work:
        result = subprocess.run(  # noqa: S603 - trusted JDK + explicit runner, data only on stdin
            command,
            cwd=work,
            env={k: os.environ[k] for k in ("PATH", "JAVA_HOME") if k in os.environ},
            input=payload,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=30,
            check=False,
        )
    outcomes = result.stdout.decode().splitlines()
    if result.returncode or len(outcomes) != len(rows) or set(outcomes) - _OUTCOMES:
        raise ReviewError("Java replay failed. Check the JDK, runner build and JSONL input types.")
    return outcomes


def _results(rows: list[str]) -> Results:
    def positions(kind: str) -> list[int]:
        return [i for i, outcome in enumerate(rows, 1) if outcome == kind]

    both = rows.count("retained") + rows.count("changed")
    return Results(
        len(rows),
        both + rows.count("removed"),
        both + rows.count("added"),
        positions("added"),
        positions("removed"),
        positions("changed"),
    )


def replay(
    base: Snapshot | None, head: Snapshot | None, model: str, target: Path, events: Path | None
) -> Replay:
    try:
        old, new = _plan(base, model), _plan(head, model)
        fixtures, generated = _fixtures(events), probes(old, new)
        outcomes = run_java(target, old, new, fixtures + generated)
        return Replay(
            model,
            output_schema(old) != output_schema(new),
            _results(outcomes[: len(fixtures)]),
            _results(outcomes[len(fixtures) :]),
            _boundary_examples(old, new, generated, outcomes[len(fixtures) :]),
        )
    except ReviewError:
        raise
    except (
        OSError,
        ValueError,
        RecursionError,
        KeyError,
        TypeError,
        SqlglotError,
        subprocess.SubprocessError,
    ):
        raise ReviewError("Cannot replay these inputs with the Kafka Streams SQL subset.") from None
