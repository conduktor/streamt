"""The opt-in GitHub review runs only the offline diff and publishes its Markdown."""

from __future__ import annotations

import subprocess
import sys
from pathlib import Path
from unittest.mock import patch

import pytest
import yaml

from streamt.integrations import github_review


@pytest.fixture
def review_env(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    (workspace / "my project").mkdir()
    for key, value in {
        "GITHUB_WORKSPACE": str(workspace),
        "GITHUB_STEP_SUMMARY": str(tmp_path / "summary.md"),
        "GITHUB_OUTPUT": str(tmp_path / "outputs"),
        "STREAMT_ACTION_MODE": "review",
        "STREAMT_ACTION_PROJECT_DIRECTORY": "my project",
        "STREAMT_ACTION_ENVIRONMENT": "",
        "STREAMT_ACTION_BASE": "HEAD~1",
        "STREAMT_ACTION_HEAD": "HEAD",
        "STREAMT_ACTION_FAIL_ON": "",
        "STREAMT_ENV": "ignored",
        "STREAMT_ACTION_OFFLINE": "false",
    }.items():
        monkeypatch.setenv(key, value)
    return workspace


def test_action_routes_review_inputs_away_from_plan() -> None:
    metadata = yaml.safe_load((Path(__file__).parents[2] / "action.yml").read_text())
    steps = metadata["runs"]["steps"]
    assert metadata["inputs"]["mode"]["default"] == "plan"
    for name in ("base", "head", "fail-on"):
        assert metadata["inputs"][name]["default"] == ""

    install, review, plan = steps[-3:]
    assert "python -I -m pip" in install["run"]
    assert install["working-directory"] == "${{ github.action_path }}"
    assert review["run"] == "python -I -m streamt.integrations.github_review"
    assert plan["run"] == "python -m streamt.integrations.github_action"
    assert plan["if"] == (
        "inputs.mode == 'plan' && inputs.base == '' && inputs.head == '' && inputs.fail-on == ''"
    )
    assert review["if"] == plan["if"].replace("==", "!=").replace("&&", "||")
    for name in ("mode", "base", "head", "fail-on", "environment", "project-directory"):
        variable = f"STREAMT_ACTION_{name.upper().replace('-', '_')}"
        assert review["env"][variable] == "${{ inputs." + name + " }}"
    assert all("${{" not in step.get("run", "") for step in steps)


@pytest.mark.parametrize("status", [0, 3])
def test_review_writes_only_summary_even_on_policy_rejection(
    review_env: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    status: int,
) -> None:
    summary = review_env.parent / "summary.md"
    summary.write_text("Previous step\n")
    report = b"## Git diff\n\n::warning::must not reach runner logs\n"
    if status == 3:
        monkeypatch.setenv("STREAMT_ACTION_ENVIRONMENT", "staging")
        monkeypatch.setenv("STREAMT_ACTION_FAIL_ON", "breaking")
    with patch("streamt.integrations.github_review.subprocess.run") as run:
        run.return_value = subprocess.CompletedProcess([], status, report, b"secret")
        assert github_review.main() == status

    argv = [
        sys.executable,
        "-I",
        "-m",
        "streamt",
        "diff",
        "-p",
        str(review_env / "my project"),
        "--base",
        "HEAD~1",
        "--head",
        "HEAD",
        "--markdown",
    ]
    if status == 3:
        argv.extend(["--env", "staging", "--fail-on", "breaking"])
    run.assert_called_once_with(
        argv,
        stdin=subprocess.DEVNULL,
        stdout=subprocess.PIPE,
        stderr=subprocess.DEVNULL,
        timeout=120,
        check=False,
    )
    assert summary.read_bytes() == b"Previous step\n" + report
    assert capsys.readouterr() == ("", "")
    assert not (review_env.parent / "outputs").exists()
    assert not (review_env / ".streamt").exists()


def test_untrusted_inputs_stay_arguments_and_removed_project_is_allowed(review_env: Path) -> None:
    argv = github_review.review_argv(
        {
            "GITHUB_WORKSPACE": str(review_env),
            "STREAMT_ACTION_MODE": "review",
            "STREAMT_ACTION_BASE": "$(expression)",
            "STREAMT_ACTION_HEAD": "${{ github.token }}",
            "STREAMT_ACTION_PROJECT_DIRECTORY": "project removed in head",
            "STREAMT_ACTION_ENVIRONMENT": "staging; whoami",
        }
    )
    assert argv[6:] == [
        str(review_env / "project removed in head"),
        "--base",
        "$(expression)",
        "--head",
        "${{ github.token }}",
        "--markdown",
        "--env",
        "staging; whoami",
    ]


@pytest.mark.parametrize(
    ("variable", "value"),
    [
        ("STREAMT_ACTION_MODE", "plan"),
        ("STREAMT_ACTION_MODE", "other"),
        ("STREAMT_ACTION_BASE", ""),
        ("STREAMT_ACTION_HEAD", "  "),
        ("STREAMT_ACTION_HEAD", "bad\n::error::secret"),
        ("STREAMT_ACTION_FAIL_ON", "unknown"),
        ("STREAMT_ACTION_PROJECT_DIRECTORY", "../other"),
        ("STREAMT_ACTION_PROJECT_DIRECTORY", "alias"),
        ("GITHUB_STEP_SUMMARY", ""),
    ],
)
def test_invalid_inputs_never_reach_cli_or_logs(
    review_env: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    variable: str,
    value: str,
) -> None:
    (review_env / "alias").symlink_to(review_env / "my project", target_is_directory=True)
    monkeypatch.setenv(variable, value)
    with patch("streamt.integrations.github_review.subprocess.run") as run:
        assert github_review.main() == 1
    run.assert_not_called()
    assert "secret" not in capsys.readouterr().err
    assert not (review_env.parent / "summary.md").exists()


@pytest.mark.parametrize("failure", ["invalid", "empty", "timeout", "oversize", "oserror"])
def test_diagnostic_is_fixed_and_incomplete_reports_are_never_published(
    review_env: Path, capsys: pytest.CaptureFixture[str], failure: str
) -> None:
    summary = review_env.parent / "summary.md"
    summary.write_text("previous\n")
    raw = b"::error::secret"
    with patch("streamt.integrations.github_review.subprocess.run") as run:
        if failure == "timeout":
            run.side_effect = subprocess.TimeoutExpired("secret", 120, output=raw)
        elif failure == "oserror":
            run.side_effect = OSError("secret")
        elif failure == "oversize":
            run.return_value = subprocess.CompletedProcess([], 0, b"x" * 1024**2, raw)
        else:
            run.return_value = subprocess.CompletedProcess(
                [], 1 if failure == "invalid" else 0, raw if failure == "invalid" else b"", raw
            )
        assert github_review.main() == 1

    assert summary.read_text() == "previous\n"
    captured = capsys.readouterr()
    assert captured.out == ""
    assert captured.err
    assert "secret" not in captured.err


def test_multiple_policies_are_passed_as_individual_allowlisted_options(
    review_env: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    import os

    monkeypatch.setenv("STREAMT_ACTION_FAIL_ON", "breaking, unowned,untested")
    assert github_review.review_argv(os.environ)[-6:] == [
        "--fail-on",
        "breaking",
        "--fail-on",
        "unowned",
        "--fail-on",
        "untested",
    ]
    monkeypatch.setenv("STREAMT_ACTION_FAIL_ON", "breaking,output-change")
    with pytest.raises(ValueError, match="Invalid"):
        github_review.review_argv(os.environ)
