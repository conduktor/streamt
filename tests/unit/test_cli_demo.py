"""The first-run demo uses the same declarations and Git comparison as a real project."""

from __future__ import annotations

import json
import os
import subprocess
import sys
import tarfile
import zipfile
from pathlib import Path
from unittest.mock import patch

import pytest
from click.testing import CliRunner

from streamt.cli import main
from streamt.cli.commands.demo import _baseline

EXAMPLE = Path(__file__).parents[2] / "examples" / "streaming-org"


def _example_files() -> dict[str, bytes]:
    return {
        path.relative_to(EXAMPLE).as_posix(): path.read_bytes()
        for path in [*EXAMPLE.rglob("*.yml"), EXAMPLE / "payments.jsonl"]
    }


def test_demo_runs_real_git_in_isolation(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "stream_project.yml").write_text("sensitive: [")
    (tmp_path / ".env").write_text("STREAMT_ENV=should-not-load")
    sentinel = tmp_path / "canary"
    for key in (
        "GIT_DIR",
        "GIT_WORK_TREE",
        "GIT_CONFIG_GLOBAL",
        "GIT_INDEX_FILE",
        "GIT_TRACE",
        "GIT_TEMPLATE_DIR",
        "STREAMT_ENV",
        "KAFKA_PASSWORD",
    ):
        monkeypatch.setenv(key, str(sentinel))
    before = set(tmp_path.iterdir())
    with (
        patch("subprocess.Popen", wraps=subprocess.Popen) as processes,
        patch("socket.socket.connect", side_effect=AssertionError("Unexpected network access")),
        patch(
            "streamt.core.parser.ProjectParser.__init__", side_effect=AssertionError("Live parser")
        ),
    ):
        result = CliRunner().invoke(main, ["-o", "json", "demo"], catch_exceptions=False)
    assert result.exit_code == 0, result.output
    assert not result.stderr
    assert set(tmp_path.iterdir()) == before
    assert "canary" not in result.output
    payload = json.loads(result.output)
    assert payload["command"] == "demo"
    assert payload["status"] == "ok"
    report = payload["data"]
    assert report["demo"]["scenario"] == "filter"
    assert report["demo"]["exported"] is False
    assert report["kind"] == "declared_git"
    assert report["base"] != report["head"]
    assert report["replay"] is None
    selection = report["declarations"]["selection"]
    assert set(selection["owners"]) == {"operations-team", "payments-team", "risk-team"}
    assert len(selection["tests"]) == 2
    assert "inventory" not in result.output
    assert not report["declarations"]["breakages"]
    assert sum("commit" in call.args[0] for call in processes.call_args_list) == 2
    assert any("cat-file" in call.args[0] for call in processes.call_args_list)
    for call in processes.call_args_list:
        assert Path(call.args[0][0]).name == "git"
        assert not Path(call.kwargs["cwd"]).exists()
        env = call.kwargs["env"]
        assert env["GIT_ALLOW_PROTOCOL"] == ""
        assert env["GIT_CONFIG_GLOBAL"] == os.devnull
        assert "KAFKA_PASSWORD" not in env
        assert str(sentinel) not in env.values()


def test_demo_text_quiet_and_deterministic_json() -> None:
    runner = CliRunner()
    text = runner.invoke(main, ["demo"])
    assert text.exit_code == 0
    assert "USD 100 to USD 200" in text.output
    assert "exposure:case_router" in text.output
    assert "streamt demo --scenario contract" in text.output
    assert not runner.invoke(main, ["--quiet", "demo"]).output
    first = runner.invoke(main, ["-o", "json", "demo"])
    gated = runner.invoke(
        main, ["-o", "json", "demo", "--scenario", "filter", "--fail-on", "breaking"]
    )
    assert first.exit_code == gated.exit_code == 0
    assert first.output == gated.output


def test_demo_replays_packaged_payments_with_selected_runner(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.chdir(tmp_path)
    (tmp_path / "payments.jsonl").write_text("untrusted local file")
    target = tmp_path / "trusted target"
    fixtures = (EXAMPLE / "payments.jsonl").read_bytes().splitlines()

    def outcomes(
        build: Path, old: dict[str, object], new: dict[str, object], rows: list[bytes]
    ) -> list[str]:
        assert build == target
        for plan, threshold in ((old, 10000), (new, 20000)):
            predicates = plan["predicates"]
            assert isinstance(predicates, list)
            assert {"column": "amount_cents", "op": "ge", "value": threshold} in predicates
        assert rows[: len(fixtures)] == fixtures
        assert len(rows) > len(fixtures)
        return ["excluded", "removed", "removed", "retained", "excluded"] + ["excluded"] * (
            len(rows) - len(fixtures)
        )

    cli = CliRunner()
    args = ["demo", "--runner-dir", str(target)]
    with patch("streamt.review.replay.run_java", side_effect=outcomes):
        text = cli.invoke(main, args, catch_exceptions=False)
        result = cli.invoke(main, ["-o", "json", *args], catch_exceptions=False)

    assert text.exit_code == result.exit_code == 0
    assert "Java replay · review_candidates · output schema unchanged" in text.output
    assert "payments.jsonl lines 2, 3" in text.output
    report = json.loads(result.output)["data"]
    assert report["replay"]["model"] == "review_candidates"
    assert report["replay"]["fixtures"] == {
        "total": 5,
        "emitted_before": 3,
        "emitted_after": 1,
        "added": [],
        "removed": [2, 3],
        "changed": [],
    }
    baseline = json.loads(cli.invoke(main, ["-o", "json", "demo"]).output)["data"]
    assert report == {**baseline, "replay": report["replay"]}


@pytest.mark.parametrize(
    ("args", "reason"),
    [
        (["--scenario", "contract", "--runner-dir", "target"], "filter scenario"),
        (["--runner-dir", ""], "explicit trusted runner"),
    ],
)
def test_invalid_replay_options_fail_before_demo(
    tmp_path: Path, args: list[str], reason: str
) -> None:
    destination = tmp_path / "unused"
    with patch("streamt.cli.commands.demo._baseline") as baseline:
        result = CliRunner().invoke(
            main, ["-o", "json", "demo", *args, "--write", str(destination)]
        )
    baseline.assert_not_called()
    assert result.exit_code == 1
    assert reason in json.loads(result.output)["errors"][0]["message"]
    assert not destination.exists()


def test_demo_replay_failure_prevents_export(tmp_path: Path) -> None:
    target = tmp_path / "missing-private-directory"
    destination = tmp_path / "unused"
    result = CliRunner().invoke(
        main, ["demo", "--runner-dir", str(target), "--write", str(destination)]
    )
    assert result.exit_code == 1
    assert "JDK 17+" in result.stderr
    assert target.name not in result.output
    assert not destination.exists()


def test_demo_contract_is_report_only_until_policy_enabled(tmp_path: Path) -> None:
    runner = CliRunner()
    args = ["-o", "json", "demo", "--scenario", "contract"]
    result = runner.invoke(main, args)
    assert result.exit_code == 0, result.output
    report = json.loads(result.output)["data"]
    assert report["demo"]["scenario"] == "contract"
    assert report["replay"] is None
    (issue,) = report["declarations"]["breakages"]
    assert issue["status"] == "new"
    assert issue["issue"]["resource"] == "exposure:case_router"
    assert issue["issue"]["column"] == "reason_code"
    destination = tmp_path / "blocked"
    rejected = runner.invoke(main, [*args, "--fail-on", "breaking", "--write", str(destination)])
    assert rejected.exit_code == 3
    payload = json.loads(rejected.output)
    assert payload["status"] == "error"
    assert payload["errors"][0]["code"] == "REVIEW_BLOCKED"
    assert payload["data"] == {**report, "rejected_by": ["breaking"]}
    assert not destination.exists()


def test_demo_exports_only_original_example_and_refuses_overwrite(tmp_path: Path) -> None:
    runner = CliRunner()
    dest = tmp_path / "new" / "project with spaces"
    args = ["-o", "json", "demo", "--scenario", "contract", "--write", str(dest)]
    exported = runner.invoke(main, args)
    assert exported.exit_code == 0, exported.output
    assert json.loads(exported.output)["data"]["demo"]["exported"] is True
    expected = _example_files()
    assert _baseline() == expected
    assert {
        p.relative_to(dest).as_posix(): p.read_bytes() for p in dest.rglob("*") if p.is_file()
    } == expected
    assert not (dest / ".git").exists()
    checked = runner.invoke(main, ["validate", "--strict", "-p", str(dest)])
    assert checked.exit_code == 0, checked.output
    manifest = dest / "stream_project.yml"
    manifest.write_text("custom edits")
    refused = runner.invoke(main, args)
    assert refused.exit_code == 1
    assert json.loads(refused.output)["errors"][0]["code"] == "DEMO_ERROR"
    assert manifest.read_text() == "custom edits"


def test_write_rejects_existing_symlink(tmp_path: Path) -> None:
    existing = tmp_path / "existing"
    existing.mkdir()
    link = tmp_path / "link"
    link.symlink_to(existing)
    result = CliRunner().invoke(main, ["demo", "--write", str(link)])
    assert result.exit_code == 1
    assert "new directory" in result.stderr
    assert not list(existing.iterdir())


def test_demo_requires_git_before_export(tmp_path: Path) -> None:
    destination = tmp_path / "unused"
    with patch("streamt.cli.commands.demo.shutil.which", return_value=None):
        result = CliRunner().invoke(main, ["-o", "json", "demo", "--write", str(destination)])
    assert result.exit_code == 1
    assert "--no-lazy-fetch" in json.loads(result.output)["errors"][0]["message"]
    assert not destination.exists()


def test_demo_distribution_data_when_supplied(tmp_path: Path) -> None:
    directory = os.environ.get("STREAMT_TEST_DISTRIBUTIONS_DIR")
    if not directory:
        pytest.skip("Package verification supplies the wheel and sdist.")
    root = Path(directory)
    (wheel,) = root.glob("streamt-*.whl")
    (sdist,) = root.glob("streamt-*.tar.gz")
    expected = _example_files()
    prefix = "streamt/_demo/"
    with zipfile.ZipFile(wheel) as archive:
        assert {
            path.removeprefix(prefix): archive.read(path)
            for path in archive.namelist()
            if path.startswith(prefix) and not path.endswith("/")
        } == expected
    with tarfile.open(sdist) as archive:
        for name, content in expected.items():
            (member,) = (
                m
                for m in archive.getmembers()
                if m.name.partition("/")[2] == f"examples/streaming-org/{name}"
            )
            assert member.isfile()
            stream = archive.extractfile(member)
            assert stream is not None
            with stream:
                assert stream.read() == content
    # Reading as a zip also exercises the Traversable API on Python 3.10.
    result = subprocess.run(
        [
            sys.executable,
            "-I",
            "-B",
            "-c",
            "import sys;sys.path.insert(0,sys.argv[1]);"
            "from streamt.cli import main;main(args=['-o','json','demo'])",
            str(wheel.resolve()),
        ],
        cwd=tmp_path,
        timeout=30,
        capture_output=True,
        check=True,
    )
    report = json.loads(result.stdout)["data"]
    assert report["demo"]["scenario"] == "filter"
    assert report["base_project"] == "streaming_org"
