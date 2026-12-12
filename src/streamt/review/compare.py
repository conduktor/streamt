"""Compare two declaration graphs. Only identifiers and fixed codes leave this module."""

from __future__ import annotations

import json
import re
from collections import defaultdict, deque
from dataclasses import dataclass

from streamt.core.contract_types import known_declared_contract_type
from streamt.review import ReviewError
from streamt.review.snapshot import Resource, Snapshot
from streamt.testing.runner import has_review_assertions, schema_declaration_errors

# One shortest path per affected node, per side. Always surface truncation.
MAX_IMPACTS = 500
MAX_PATH = 32
MAX_FINDINGS = 1000
_METADATA = {"description", "owners", "owner", "repo", "url", "tags", "language", "tool"}
_FIELDS = {
    "sql": "transformation",
    "macro_inputs": "macro",
    "columns": "declared_schema",
    "contract": "declared_schema",
    "schema": "declared_schema",
    "ownership": "ownership",
    "runtime": "runtime",
    "environment": "runtime",
    "executor": "runtime",
    "topic": "topic",
    "materialized": "runtime",
    "consumer_group": "physical_identity",
    "consumes": "relationships",
    "produces": "relationships",
    "depends_on": "relationships",
    "dependencies": "relationships",
    "from": "relationships",
    "assertions": "tests",
    "model": "relationships",
    "type": "configuration",
}
_SAFE = re.compile(r"[a-zA-Z0-9_][a-zA-Z0-9_@.+-]{0,127}\Z")


def public_name(value: str) -> str:
    """Only simple identifiers may enter a report. A path or URL is never a name."""
    if not _SAFE.fullmatch(value):
        raise ReviewError("A declared identifier cannot be represented safely in the report.")
    return value


@dataclass(frozen=True)
class Change:
    resource: str
    action: str
    fields: tuple[str, ...]
    reasons: tuple[str, ...]
    conclusion: str


@dataclass(frozen=True)
class Impact:
    origin: str
    resource: str
    path: tuple[str, ...]
    side: str
    owner: str | None
    conclusion: str


@dataclass(frozen=True, order=True)
class Issue:
    resource: str
    dependency: str
    reason: str
    column: str = ""


@dataclass(frozen=True)
class Breakage:
    issue: Issue
    status: str
    conclusion: str = "declared_breakage"


@dataclass(frozen=True)
class SelectedTest:
    name: str
    target: str
    kind: str


@dataclass(frozen=True)
class Selection:
    resources: list[str]
    owners: dict[str, list[str]]
    tests: list[SelectedTest]
    unowned_applications: list[str]
    untested_models: list[str]


@dataclass(frozen=True)
class Comparison:
    selection: Selection
    changes: list[Change]
    impacts: list[Impact]
    breakages: list[Breakage]
    coverage_gaps: list[str]


def _topic(resource: Resource) -> object:
    raw = resource.fields.get("topic")
    name = raw.get("name") if isinstance(raw, dict) else raw
    return name or resource.key.split(":", 1)[1]


def _requiredness(resource: Resource) -> dict[str, bool]:
    contract = resource.fields.get("contract")
    if isinstance(contract, dict):
        return {
            c["name"]: not c["nullable"] for c in contract.get("columns", []) if "nullable" in c
        }
    columns = resource.fields.get("columns")
    return (
        {c["name"]: c.get("required", False) for c in columns} if isinstance(columns, list) else {}
    )


def _change(key: str, old: Resource | None, new: Resource | None) -> Change | None:
    if old is None or new is None:
        action = "added" if old is None else "removed"
        return Change(key, action, (), (action,), "potential_impact")
    # YAML booleans compare equal to numbers in Python. Compare typed values
    # before reducing the diff to public field names, including credential changes.
    fields = {
        name
        for name in old.fields.keys() | new.fields.keys()
        if name not in old.fields
        or name not in new.fields
        or json.dumps(old.fields[name], sort_keys=True)
        != json.dumps(new.fields[name], sort_keys=True)
    }
    if old.dependencies != new.dependencies:
        fields.add("dependencies")
    if not fields:
        return None
    reasons = {"metadata" if f in _METADATA else _FIELDS.get(f, "configuration") for f in fields}
    if "declared_schema" in reasons:
        before, after = _requiredness(old), _requiredness(new)
        if any(before[c] != after[c] for c in before.keys() & after.keys()):
            reasons.add("requiredness")
    if _topic(old) != _topic(new):
        reasons.add("physical_identity")
    public = {f if f in _FIELDS or f in _METADATA else "configuration" for f in fields}
    level = "information" if reasons <= {"metadata"} else "potential_impact"
    return Change(key, "modified", tuple(sorted(public)), tuple(sorted(reasons)), level)


def _refs(resource: Resource, field: str) -> list[str]:
    refs = resource.fields.get(field)
    if not isinstance(refs, list):
        return []
    return [
        f"model:{ref['ref']}" if ref.get("ref") else f"source:{ref['source']}"
        for ref in refs
        if isinstance(ref, dict) and (ref.get("ref") or ref.get("source"))
    ]


def _check_contract(
    consumer: Resource, producer: Resource, issues: set[Issue], gaps: set[str]
) -> None:
    expected = consumer.fields.get("columns")
    if not isinstance(expected, list) or not expected:
        gaps.add(f"no_consumer_columns {consumer.key}")
        return
    contract = producer.fields.get("contract")
    raw = contract.get("columns") if isinstance(contract, dict) else producer.fields.get("columns")
    if not isinstance(raw, list) or not raw:
        gaps.add(f"unknown_schema {producer.key}")
        return
    columns = {c["name"]: c for c in raw}
    for required in expected:
        name = public_name(required["name"])
        if name not in columns:
            issues.add(Issue(consumer.key, producer.key, "missing_column", name))
            continue
        actual = known_declared_contract_type(columns[name].get("type"))
        wanted = known_declared_contract_type(required.get("type"))
        if wanted is None or actual is None:
            gaps.add(f"unknown_column_type {producer.key}.{name}")
        elif wanted != actual:
            issues.add(Issue(consumer.key, producer.key, "column_type_mismatch", name))


def _graph(
    resources: dict[str, Resource],
    changes: list[Change],
    side: str,
    impacts: list[Impact],
    coverage: set[str],
    affected: set[str],
) -> set[Issue]:
    edges: dict[str, list[str]] = defaultdict(list)
    issues: set[Issue] = set()
    gaps: set[str] = set()
    checks = 0
    for key, resource in sorted(resources.items()):
        for dependency in resource.dependencies:
            if not key.startswith("test:"):
                edges[dependency].append(key)
            if dependency not in resources:
                issues.add(Issue(key, dependency, "missing_reference"))
        if key.startswith("test:") and resource.fields["type"] == "schema":
            target = resource.dependencies[0]
            if target in resources:
                columns = resources[target].fields.get("columns")
                declared = {c["name"] for c in columns} if isinstance(columns, list) else set()
                _, missing = schema_declaration_errors(resource.fields.get("assertions"), declared)
                for name in missing:
                    issues.add(Issue(key, target, "missing_test_column", public_name(name)))
        if key.startswith("exposure:"):
            for target in _refs(resource, "produces"):
                if target not in resources:
                    issues.add(Issue(key, target, "missing_output"))
            for source in _refs(resource, "consumes"):
                if source in resources:
                    checks += 1
                    if checks > 4096:
                        raise ReviewError("Too many consumer contracts to review.")
                    _check_contract(resource, resources[source], issues, gaps)
        if len(issues) + len(gaps) > MAX_FINDINGS:
            raise ReviewError("Too many contract findings to report.")
    coverage.update(f"{side} {gap}" for gap in gaps)

    # Select the whole affected set even when the path display is truncated.
    # A project-level runtime or policy change can affect every deployment.
    pending: deque[str] = deque()
    for change in changes:
        root = change.resource
        if root not in resources:
            continue
        if root.startswith("test:"):
            affected.update(resources[root].dependencies)
        elif root.startswith("project:"):
            if change.conclusion != "information":
                affected.update(k for k in resources if not k.startswith(("project:", "test:")))
        else:
            affected.add(root)
            if change.conclusion != "information":
                pending.append(root)
    reached: set[str] = set()
    while pending:
        current = pending.popleft()
        if current not in reached:
            reached.add(current)
            pending.extend(edges.get(current, ()))
    affected.update(reached)

    for change in changes:
        root = change.resource
        if root not in resources or change.conclusion == "information":
            continue
        paths: deque[tuple[str, ...]] = deque([(root,)])
        seen = {root}
        while paths:
            path = paths.popleft()
            for child in edges.get(path[-1], ()):
                if child in seen:
                    continue
                if len(impacts) >= MAX_IMPACTS or len(path) >= MAX_PATH:
                    coverage.add(f"{side} impact_paths_truncated")
                    return issues
                seen.add(child)
                expanded = (*path, child)
                impacts.append(
                    Impact(root, child, expanded, side, resources[child].owner, "potential_impact")
                )
                paths.append(expanded)
    return issues


def _select(
    before: dict[str, Resource], after: dict[str, Resource], affected: set[str]
) -> Selection:
    """Use both versions to route reviews, and the proposed version to select tests."""
    owners: dict[str, list[str]] = defaultdict(list)
    unowned = []
    untested = set()
    tests = []
    selected = sorted(affected & (before.keys() | after.keys()))
    for key in selected:
        prior, current = before.get(key), after.get(key)
        for owner in {name for r in (prior, current) if r for name in r.display_owners}:
            owners[owner].append(key)
        resource = after[key] if key in after else before[key]
        if (
            key.startswith("exposure:")
            and resource.fields.get("type") == "application"
            and not resource.declared_owners
        ):
            unowned.append(key)
        if (
            key.startswith("model:")
            and current
            and (current.fields.get("sql") or current.fields.get("macro"))
        ):
            untested.add(key)
    for key, test in sorted(after.items()):
        if not key.startswith("test:") or not has_review_assertions(
            str(test.fields["type"]), test.fields.get("assertions"), test.fields.get("sample_size")
        ):
            continue
        target = test.dependencies[0]
        if target in after and target in affected:
            tests.append(SelectedTest(key.split(":", 1)[1], target, str(test.fields["type"])))
            untested.discard(target)
    return Selection(selected, dict(sorted(owners.items())), tests, unowned, sorted(untested))


def compare(base: Snapshot | None, head: Snapshot | None) -> Comparison:
    """Keep historical paths separate, including removed consumers and reversed edges."""
    if base is None and head is None:
        raise ReviewError("No streamt project in either commit at the requested path.")
    gaps: set[str] = set()
    for side, snapshot in (("base", base), ("head", head)):
        if snapshot is None:
            continue
        gaps.update(f"{side} {gap}" for gap in snapshot.gaps)
        for resource in snapshot.resources.values():
            for key in (resource.key, *resource.dependencies):
                public_name(key.partition(":")[2])
            if resource.key.startswith("exposure:"):
                for name in _refs(resource, "produces") + _refs(resource, "consumes"):
                    public_name(name.partition(":")[2])
    before = base.resources if base else {}
    after = head.resources if head else {}
    changes = [
        change
        for key in sorted(before.keys() | after.keys())
        if (change := _change(key, before.get(key), after.get(key))) is not None
    ]
    impacts: list[Impact] = []
    affected: set[str] = set()
    old = _graph(before, changes, "base", impacts, gaps, affected)
    new = _graph(after, changes, "head", impacts, gaps, affected)
    breakages = [
        Breakage(issue, "resolved" if issue not in new else "existing" if issue in old else "new")
        for issue in sorted(old | new)
    ]
    return Comparison(_select(before, after, affected), changes, impacts, breakages, sorted(gaps))
