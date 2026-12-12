"""Git diff mode must not fall through to live project parsing, even on errors."""

from __future__ import annotations

import json
from pathlib import Path

import pytest
from click.testing import CliRunner

from streamt.cli import main
from streamt.review import report
from streamt.review.git import GitTree

_BASE = b"""
project: {name: orders}
runtime: {kafka: {bootstrap_servers: 'old-credential-canary:9092'}}
models:
  - name: ingress
  - name: orders
    sql: SELECT id FROM {{ ref('ingress') }} WHERE id = 'private-query-canary'
    columns: [{name: id, type: STRING}]
exposures:
  - name: invoice
    type: application
    owner: finance
    repo: 'https://user:url-canary@example.org'
    consumes: [{ref: orders}]
    columns: [{name: id, type: STRING}]
"""
_HEAD = _BASE.replace(b"old-credential", b"new-credential").replace(b"private-query", b"new-query")
_REFS = ["--base", "main", "--head", "branch"]


def _trees(monkeypatch: pytest.MonkeyPatch, old: bytes, new: bytes) -> None:
    def read(_path: Path, base: str, head: str) -> tuple[GitTree, GitTree]:
        assert (base, head) == ("main", "branch")
        return (
            GitTree("a" * 40, ".", {"stream_project.yml": old}),
            GitTree("b" * 40, ".", {"stream_project.yml": new}),
        )

    monkeypatch.setattr(report, "read_trees", read)


@pytest.fixture(autouse=True)
def _no_live(monkeypatch: pytest.MonkeyPatch) -> None:
    def forbidden(*_args: object, **_kwargs: object) -> None:
        raise AssertionError("Git mode reached a live or template boundary")

    monkeypatch.setattr("streamt.core.parser.ProjectParser.__init__", forbidden)
    monkeypatch.setattr("streamt.cli.commands.diff.make_kafka_deployer", forbidden)
    monkeypatch.setattr("streamt.deployer.state.LocalState.__init__", forbidden)
    monkeypatch.setattr("jinja2.Template.render", forbidden)
    monkeypatch.setattr("dotenv.load_dotenv", forbidden)
    monkeypatch.setenv("STREAMT_ENV", "private-env-canary")


def test_git_cli_has_separate_redacted_deterministic_schema(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trees(monkeypatch, _BASE, _HEAD)
    runner = CliRunner()
    args = ["-o", "json", "diff", *_REFS, "--fail-on", "breaking"]
    result = runner.invoke(main, args, catch_exceptions=False)
    assert result.exit_code == 0
    assert "canary" not in result.output
    data = json.loads(result.output)["data"]
    assert data["kind"] == "declared_git"
    assert data["version"] == 1
    assert data["base"] == "a" * 40
    assert data["head"] == "b" * 40
    assert data["environment"] is None
    assert data["replay"] is None
    assert [c["fields"] for c in data["declarations"]["changes"]] == [["sql"], ["runtime"]]
    assert data["declarations"]["impacts"][1]["owner"] == "finance"
    monkeypatch.setenv("STREAMT_ENV", "another-env")
    assert runner.invoke(main, args).output == result.output
    assert not runner.invoke(main, ["--quiet", "diff", *_REFS]).output


@pytest.mark.parametrize("options", [[], ["--markdown"]])
def test_text_and_summary_include_the_owner_and_return_full_rejection(
    monkeypatch: pytest.MonkeyPatch, options: list[str]
) -> None:
    _trees(monkeypatch, _BASE, _HEAD.replace(b"name: id,", b"name: removed,", 1))
    args = ["diff", *_REFS, *options]
    result = CliRunner().invoke(main, [*args, "--fail-on", "breaking"], catch_exceptions=False)
    assert result.exit_code == 3
    assert "missing_column (id)" in result.output
    assert "exposure:invoice" in result.output
    assert "finance" in result.output
    assert "canary" not in result.output
    assert result.output.startswith("## ") is bool(options)
    assert CliRunner().invoke(main, args).exit_code == 0


def test_no_new_breakage_does_not_block(monkeypatch: pytest.MonkeyPatch) -> None:
    broken = _BASE.replace(b"name: id,", b"name: renamed,", 1)
    _trees(monkeypatch, broken, broken)
    result = CliRunner().invoke(main, ["diff", *_REFS, "--fail-on", "breaking"])
    assert result.exit_code == 0
    assert "existing" in result.output


@pytest.mark.parametrize(
    "flags",
    [
        ["--base", "main"],
        ["--head", "branch"],
        ["--events", "data.jsonl"],
        [*_REFS, "--fail-on", "output-change"],
        [*_REFS, "--runner-dir", "missing"],
        [*_REFS, "--model", "unknown"],
        [*_REFS, "--markdown"],
        _REFS,
    ],
)
def test_unusable_git_input_fails_closed(monkeypatch: pytest.MonkeyPatch, flags: list[str]) -> None:
    _trees(monkeypatch, _BASE, b"not-valid-canary: [")
    result = CliRunner().invoke(main, ["-o", "json", "diff", *flags], catch_exceptions=False)
    assert result.exit_code == 1
    assert json.loads(result.output)["errors"][0]["code"] == "GIT_REVIEW_ERROR"
    assert "canary" not in result.output


def test_ownership_and_test_policies_are_scoped_to_affected_resources(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    _trees(
        monkeypatch,
        _BASE,
        _BASE.replace(b"    owner: finance\n", b"").replace(b"private-query", b"changed"),
    )
    result = CliRunner().invoke(
        main,
        [
            "-o",
            "json",
            "diff",
            *_REFS,
            "--fail-on",
            "unowned",
            "--fail-on",
            "untested",
        ],
    )
    assert result.exit_code == 3
    data = json.loads(result.output)["data"]
    assert data["rejected_by"] == ["unowned", "untested"]
    selected = data["declarations"]["selection"]
    assert selected["unowned_applications"] == ["exposure:invoice"]
    assert selected["owners"] == {"finance": ["exposure:invoice"]}
    assert selected["untested_models"] == ["model:orders"]


def test_multiteam_example_routes_review_and_selects_tests_without_execution(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    root = Path(__file__).parents[2] / "examples/streaming-org"
    files = {p.relative_to(root).as_posix(): p.read_bytes() for p in root.rglob("*.yml")}
    new = {
        k: v.replace(b"amount_cents >= 10000", b"amount_cents > 10000") for k, v in files.items()
    }
    monkeypatch.setattr(
        report,
        "read_trees",
        lambda *_: (GitTree("a" * 40, ".", files), GitTree("b" * 40, ".", new)),
    )
    result = CliRunner().invoke(
        main,
        [
            "-o",
            "json",
            "diff",
            *_REFS,
            "--fail-on",
            "breaking",
            "--fail-on",
            "unowned",
            "--fail-on",
            "untested",
        ],
        catch_exceptions=False,
    )
    assert result.exit_code == 0
    review = json.loads(result.output)["data"]["declarations"]
    selection = review["selection"]
    assert selection["owners"] == {
        "operations-team": ["exposure:case_router"],
        "payments-team": ["model:review_candidates"],
        "risk-team": ["exposure:risk_engine", "source:risk_decisions"],
    }
    assert "inventory" not in result.output
    assert [test["name"] for test in selection["tests"]] == [
        "candidate_amount_present",
        "candidate_id_present",
    ]
    assert review["impacts"][-1]["path"] == [
        "model:review_candidates",
        "exposure:risk_engine",
        "source:risk_decisions",
        "exposure:case_router",
    ]


@pytest.mark.parametrize("field_type", ["STRING", "BIGINT", "BOOLEAN", "INT", "DOUBLE"])
def test_first_review_download_detects_producer_only_rename(
    monkeypatch: pytest.MonkeyPatch, field_type: str
) -> None:
    """The one-topic website example must exercise a real consumer breakage."""
    sample = Path(__file__).resolve().parents[2] / "docs/assets/stream_project.yml"
    original = sample.read_text(encoding="utf-8").replace("STRING", field_type)
    renamed = original.replace('"reason_code"', '"new_code"', 1)
    _trees(monkeypatch, original.encode(), renamed.encode())
    result = CliRunner().invoke(
        main, ["-o", "json", "diff", *_REFS, "--fail-on", "breaking"], catch_exceptions=False
    )
    assert result.exit_code == 3, result.output
    data = json.loads(result.output)["data"]["declarations"]
    assert set(data["selection"]["owners"]) == {"risk-team", "operations-team"}
    [change] = data["breakages"]
    assert change["status"] == "new"
    assert change["issue"] == {
        "reason": "missing_column",
        "column": "reason_code",
        "resource": "exposure:case_router",
        "dependency": "source:input_events",
    }
