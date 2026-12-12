"""Read declarations from committed bytes. Never resolve credentials or run templates."""

from __future__ import annotations

import math
import re
from dataclasses import dataclass, field, replace
from graphlib import CycleError, TopologicalSorter

import yaml
from jsonschema import Draft202012Validator
from yaml.constructor import SafeConstructor
from yaml.nodes import MappingNode, Node, ScalarNode

from streamt.core.deployment_state import validate_deployment_state_config
from streamt.core.models import (
    CURRENT_API_VERSION,
    ConnectionConfig,
    DataTest,
    Defaults,
    Exposure,
    ExposureRef,
    FromRef,
    LifecycleConfig,
    Model,
    ProjectInfo,
    Rules,
    RuntimeConfig,
    Source,
    UDFDeclaration,
)
from streamt.review import ReviewError

_MAX_FILES = 256
_MAX_BYTES = 4 * 1024 * 1024
_MAX_FILE_BYTES = 512 * 1024
_MAX_NODES = 50_000
_MAX_DEPTH = 32
_MAX_RESOURCES = 512
_MAX_EDGES = 4096
_IDENTIFIER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}")
_OWNER = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_.-]{0,127}(?:@[A-Za-z0-9.-]{1,128})?")
_SECTIONS: dict[str, type[Source | Model | Exposure | DataTest]] = {
    "sources": Source,
    "models": Model,
    "exposures": Exposure,
    "tests": DataTest,
}
_SETTINGS: dict[str, type[Defaults | Rules | LifecycleConfig]] = {
    "defaults": Defaults,
    "rules": Rules,
    "lifecycle": LifecycleConfig,
}
# Runtime model validators may stat SSL files. Check only the static, trusted DSL schema.
_RUNTIME = Draft202012Validator(RuntimeConfig.model_json_schema())


@dataclass(frozen=True)
class Resource:
    key: str
    # These values can contain credentials. They are for private comparison only.
    fields: dict[str, object] = field(repr=False)
    dependencies: tuple[str, ...]
    owner: str | None = None

    @property
    def declared_owners(self) -> tuple[str, ...]:
        names = [self.fields.get("owner")]
        owners = self.fields.get("owners")
        if isinstance(owners, list):
            names.extend(person.get("name") for person in owners)
        return tuple(name for name in names if isinstance(name, str) and name.strip())

    @property
    def display_owners(self) -> set[str]:
        return {name for name in self.declared_owners if _OWNER.fullmatch(name)}


@dataclass(frozen=True)
class Snapshot:
    project: str
    resources: dict[str, Resource]
    gaps: tuple[str, ...]


class _Loader(yaml.SafeLoader):
    """Only ordinary JSON-like YAML data, with a budget enforced during composition."""

    # Project review does not inherit third-party constructors registered on SafeLoader.
    yaml_constructors = {
        f"tag:yaml.org,2002:{kind}": getattr(SafeConstructor, f"construct_yaml_{kind}")
        for kind in ("map", "seq", "str", "null", "int", "float", "bool")
    }
    depth = 0
    count = 0

    def compose_node(self, parent: Node | None, index: int) -> Node:
        event = self.peek_event()  # type: ignore[no-untyped-call]
        if getattr(event, "anchor", None) is not None or getattr(event, "tag", None) is not None:
            raise ReviewError(
                "YAML anchors, aliases and explicit tags are unsupported in Git review."
            )
        self.depth += 1
        self.count += 1
        if self.depth > _MAX_DEPTH or self.count > _MAX_NODES:
            raise ReviewError("The Git review YAML depth or node limit was exceeded.")
        node = super().compose_node(parent, index)
        self.depth -= 1
        if node is None or node.tag not in self.yaml_constructors:
            raise ReviewError("Unsupported YAML data in Git review.")
        if isinstance(node, MappingNode):
            keys: set[str] = set()
            for key, _ in node.value:
                if key.tag != "tag:yaml.org,2002:str" or key.value in keys:
                    raise ReviewError("YAML keys must be unique strings in Git review.")
                keys.add(key.value)
        if isinstance(node, ScalarNode) and node.tag.endswith((":int", ":float")):
            if len(node.value) > 128:
                raise ReviewError("A YAML number exceeds the Git review limit.")
            if node.tag.endswith(":float") and not math.isfinite(self.construct_yaml_float(node)):
                raise ReviewError("Non-finite YAML numbers are unsupported in Git review.")
        return node


@dataclass
class _Budget:
    nodes: int = 0

    def load(self, content: bytes) -> dict[str, object]:
        loader = _Loader(content.decode("utf-8"))
        loader.count = self.nodes
        try:
            data = loader.get_single_data()
            self.nodes = loader.count
        finally:
            loader.dispose()
        if not isinstance(data, dict):
            raise ReviewError("Expected a YAML object in the committed declarations.")
        return data


def _name(value: str) -> str:
    if not _IDENTIFIER.fullmatch(value):
        raise ReviewError("Unsupported declaration name in Git review.")
    return value


def _reference(value: FromRef | ExposureRef) -> str:
    if value.source is not None and value.ref is None:
        return "source:" + _name(value.source)
    if value.ref is not None and value.source is None:
        return "model:" + _name(value.ref)
    raise ReviewError("A declaration must reference exactly one source or model.")


_SQL_TOKEN = re.compile(r"""--|/\*|['"`]|\{[{%#]|[a-zA-Z_]+""")
_LITERAL_CALL = re.compile(
    r"""\s*(ref|source)\s*\(\s*(["'])([a-zA-Z0-9_][a-zA-Z0-9_.-]{0,127})\2\s*\)\s*"""
)


def _sql_dependencies(sql: str, gaps: set[str]) -> set[str]:
    """Recognize literal calls outside SQL comments and strings without rendering Jinja."""
    dependencies: set[str] = set()
    pos = 0
    table_expected = False
    while match := _SQL_TOKEN.search(sql, pos):
        token = match[0]
        pos = match.end()
        if token in ("--", "/*", "{#"):
            end = {"--": "\n", "/*": "*/", "{#": "#}"}[token]
            close = sql.find(end, pos)
            if close == -1:
                if token != "--":
                    gaps.add("opaque_sql")
                break
            pos = close + len(end)
            continue
        if token == "{%":
            # A conditional could make even a literal ref optional.
            gaps.add("opaque_sql")
            return set()
        if token == "{{":
            close = sql.find("}}", pos)
            if close == -1:
                gaps.add("opaque_sql")
                break
            call = _LITERAL_CALL.fullmatch(sql, pos, close)
            if call:
                dependencies.add(("source:" if call[1] == "source" else "model:") + call[3])
            else:
                gaps.add("opaque_sql")
            pos = close + 2
            table_expected = False
            continue
        if table_expected:
            gaps.add("opaque_sql")
        table_expected = token.lower() in ("from", "join")
        if token in ("'", '"', "`"):
            while pos < len(sql):
                # A quoted macro can change a value, but cannot establish a table edge.
                if sql[pos] == "{" and (
                    sql.startswith("{%", pos)
                    or (sql.startswith("{{", pos) and not _LITERAL_CALL.match(sql, pos + 2))
                ):
                    gaps.add("opaque_sql")
                if sql[pos] == "\\" or sql.startswith(token * 2, pos):
                    pos += 2
                elif sql[pos] == token:
                    pos += 1
                    break
                else:
                    pos += 1
            else:
                gaps.add("opaque_sql")
    if not dependencies or table_expected:
        gaps.add("opaque_sql")
    return dependencies


def _environment(
    files: dict[str, bytes], environment: str | None, budget: _Budget
) -> dict[str, object]:
    paths = [p for p in files if re.fullmatch(r"environments/[^/]+\.ya?ml", p)]
    if environment is None:
        if paths:
            raise ReviewError("Choose a committed environment with --env for Git review.")
        return {}
    if not re.fullmatch(r"[A-Za-z0-9][A-Za-z0-9-]{0,127}", environment):
        raise ReviewError("Invalid Git review environment name.")
    selected = [p for p in paths if p.rsplit(".", 1)[0] == "environments/" + environment]
    if len(selected) != 1:
        raise ReviewError("Expected exactly one matching committed environment file.")
    data = budget.load(files[selected[0]])
    info = data.get("environment", {})
    safety = data.get("safety", {})
    if (
        set(data) - {"environment", "safety", "runtime", "deployment_state"}
        or "runtime" not in data
        or not isinstance(info, dict)
        or set(info) - {"name", "description", "protected"}
        or info.get("name", environment) != environment
        or not isinstance(info.get("description", ""), str)
        or not isinstance(info.get("protected", False), bool)
        or not isinstance(safety, dict)
        or set(safety)
        - {"confirm_apply", "allow_destructive", "require_reviewed_plan", "require_remote_state"}
        or any(not isinstance(value, bool) for value in safety.values())
    ):
        raise ReviewError("Invalid committed environment declaration.")
    return data


def _project(data: dict[str, object], env: dict[str, object]) -> Resource:
    allowed = {"apiVersion", "project", "runtime", "deployment_state", "connections", "udfs"}
    if set(data) - allowed - _SECTIONS.keys() - _SETTINGS.keys():
        raise ReviewError("Unsupported project field in Git review.")
    if data.get("apiVersion", CURRENT_API_VERSION) != CURRENT_API_VERSION:
        raise ReviewError("Unsupported committed streamt API version.")
    project = ProjectInfo.model_validate(data.get("project"))
    fields = project.model_dump(exclude_unset=True)
    fields.update({key: data[key] for key in allowed - {"project", "apiVersion"} if key in data})
    fields.update(env)
    if not _RUNTIME.is_valid(fields.get("runtime")):
        raise ReviewError("Invalid committed runtime structure.")
    if "deployment_state" in fields:
        validate_deployment_state_config(fields["deployment_state"])
    for key, model in _SETTINGS.items():
        if key in data:
            model.model_validate(data[key])
            fields[key] = data[key]
    connections = fields.get("connections", {})
    udfs = fields.get("udfs", [])
    if not isinstance(connections, dict) or not isinstance(udfs, list):
        raise ReviewError("Invalid project connections or UDF declarations.")
    for connection in connections.values():
        ConnectionConfig.model_validate(connection)
    if len({_name(UDFDeclaration.model_validate(u).name) for u in udfs}) != len(udfs):
        raise ReviewError("Duplicate UDF declaration.")
    return Resource("project:" + _name(project.name), fields, ())


def _resource(
    declaration: Source | Model | Exposure,
    macros: dict[str, str],
    gaps: set[str],
    producers: dict[str, set[str]],
) -> Resource:
    fields = declaration.model_dump(
        mode="json", by_alias=True, exclude_unset=True, exclude_none=True
    )
    dependencies: set[str] = set()
    if isinstance(declaration, Model):
        key = "model:" + _name(declaration.name)
        if declaration.macro:
            gaps.add("opaque_macro")
            # Templates may include other templates dynamically. Compare the entire
            # committed macro directory conservatively, without interpreting any code.
            fields["macro_inputs"] = macros
            if f"macros/{declaration.macro}.sql.j2" not in macros:
                gaps.add("missing_macro")
        elif declaration.sql:
            unknown: set[str] = set()
            dependencies = _sql_dependencies(declaration.sql, unknown)
            if unknown and macros:
                fields["macro_inputs"] = macros
            gaps.update(unknown)
        elif declaration.from_:
            dependencies = {_reference(ref) for ref in declaration.from_}
        if declaration.contract and len(
            {_name(c.name) for c in declaration.contract.columns}
        ) != len(declaration.contract.columns):
            raise ReviewError("Duplicate contract column name.")
        if declaration.contract and not declaration.columns:
            fields["columns"] = [
                {
                    "name": column.name,
                    "type": column.type,
                    **({"required": not column.nullable} if column.nullable is not None else {}),
                }
                for column in declaration.contract.columns
            ]
    elif isinstance(declaration, Exposure):
        key = "exposure:" + _name(declaration.name)
        dependencies = {_reference(ref) for ref in declaration.consumes + declaration.depends_on}
        for ref in declaration.produces:
            producers.setdefault(_reference(ref), set()).add(key)
        for relation in ("consumes", "depends_on", "produces"):
            if relation in fields:
                fields[relation].sort(key=lambda ref: (ref.get("source", ""), ref.get("ref", "")))
    else:
        key = "source:" + _name(declaration.name)
    columns = fields.get("columns", [])
    if len({_name(column["name"]) for column in columns}) != len(columns):
        raise ReviewError("Duplicate declared column name.")
    resource = Resource(key, fields, tuple(sorted(dependencies)))
    if set(resource.declared_owners) - resource.display_owners:
        gaps.add("redacted_owner")
    return replace(
        resource, owner=next((o for o in resource.declared_owners if _OWNER.fullmatch(o)), None)
    )


def _snapshot(files: dict[str, bytes], environment: str | None) -> Snapshot | None:
    roots = [p for p in ("stream_project.yml", "stream_project.yaml") if p in files]
    if not roots:
        return None
    if len(roots) != 1:
        raise ReviewError("Ambiguous committed streamt project files.")
    paths = [
        p
        for p in sorted(files)
        if p == roots[0]
        or p.startswith("macros/")
        or re.fullmatch(r"(?:models|sources|tests|exposures|environments)/[^/]+\.ya?ml", p)
    ]
    sizes = [len(files[p]) for p in paths]
    if len(paths) > _MAX_FILES or max(sizes) > _MAX_FILE_BYTES or sum(sizes) > _MAX_BYTES:
        raise ReviewError("Committed declarations exceed Git review input limits.")
    budget = _Budget()
    data = budget.load(files[roots[0]])
    project = _project(data, _environment(files, environment, budget))
    macros = {p: files[p].decode("utf-8") for p in paths if p.startswith("macros/")}
    macro_size = sum(len(files[p]) for p in macros)
    macro_budget = _MAX_BYTES
    resources = {project.key: project}
    producers: dict[str, set[str]] = {}
    tests: dict[str, DataTest] = {}
    gaps: set[str] = set()
    if "${" in str(project.fields["runtime"]):
        gaps.add("symbolic_environment")
    for path in paths:
        section = path.partition("/")[0]
        if section in _SECTIONS:
            split = budget.load(files[path])
            extra = split.get(section)
            if set(split) != {section} or not isinstance(extra, list):
                raise ReviewError("Invalid split streamt declaration file.")
            current = data.setdefault(section, [])
            if not isinstance(current, list):
                raise ReviewError("Expected a list of streamt declarations.")
            current.extend(extra)
    for section, model in _SECTIONS.items():
        items = data.get(section, [])
        if not isinstance(items, list):
            raise ReviewError("Expected a list of streamt declarations.")
        for item in items:
            if len(resources) + len(tests) >= _MAX_RESOURCES:
                raise ReviewError("The Git review declaration limit was exceeded.")
            declaration = model.model_validate(item)
            if isinstance(declaration, DataTest):
                if _name(declaration.name) in tests:
                    raise ReviewError("Duplicate test declaration.")
                tests[declaration.name] = declaration
                continue
            resource = _resource(declaration, macros, gaps, producers)
            if "macro_inputs" in resource.fields:
                macro_budget -= macro_size
                if macro_budget < 0:
                    raise ReviewError("Committed macro inputs exceed the Git review limit.")
            if resource.key in resources or (
                isinstance(declaration, Model) and "source:" + declaration.name in resources
            ):
                raise ReviewError("Duplicate or ambiguous logical declaration name.")
            resources[resource.key] = resource
    for test in tests.values():
        key = "test:" + test.name
        target = "source:" + _name(test.model)
        if target not in resources:
            target = "model:" + test.model
        resources[key] = Resource(key, test.model_dump(mode="json", exclude_unset=True), (target,))
    for target, apps in producers.items():
        if target in resources:
            resource = resources[target]
            inputs = tuple(sorted(apps.union(resource.dependencies)))
            resources[target] = replace(resource, dependencies=inputs)
    graph = {key: resource.dependencies for key, resource in resources.items()}
    missing_outputs = sum(len(apps) for key, apps in producers.items() if key not in resources)
    if sum(map(len, graph.values())) + missing_outputs > _MAX_EDGES:
        raise ReviewError("The Git review dependency limit was exceeded.")
    try:
        TopologicalSorter(graph).prepare()
    except CycleError:
        raise ReviewError("The committed declarations contain a dependency cycle.") from None
    return Snapshot(
        project.key.partition(":")[2], dict(sorted(resources.items())), tuple(sorted(gaps))
    )


def parse_snapshot(files: dict[str, bytes], environment: str | None = None) -> Snapshot | None:
    """Read one committed project or return None when the project file is absent."""
    try:
        return _snapshot(files, environment)
    except ReviewError:
        raise
    except (yaml.YAMLError, ValueError, TypeError, AttributeError, ArithmeticError, RecursionError):
        # YAML and Pydantic diagnostics can contain values, file fragments or credentials.
        raise ReviewError("Invalid or unsupported committed streamt declaration.") from None
