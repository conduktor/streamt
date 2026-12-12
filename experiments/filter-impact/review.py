"""Try a real Git review on a temporary project using the installed streamt CLI."""

import argparse
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

import yaml


def demonstrate(root: Path, runner: Path | None, *, external: bool) -> str:
    """Exercise a filter change ordinary fixtures miss, then break an explicit contract."""
    git = shutil.which("git")
    if not git:
        raise RuntimeError("Install Git with --no-lazy-fetch support.")
    cli = [sys.executable, "-I", "-m", "streamt"]
    env = {k: v for k, v in os.environ.items() if not k.startswith(("GIT_", "STREAMT_"))}
    env.update(GIT_CONFIG_GLOBAL=os.devnull, GIT_CONFIG_NOSYSTEM="1", GIT_ALLOW_PROTOCOL="")

    def run(*args: str, expected: int = 0) -> str:
        result = subprocess.run(  # noqa: S603
            args, cwd=root, env=env, capture_output=True, text=True, timeout=45, check=False
        )
        if result.returncode != expected:
            raise RuntimeError(
                f"Unexpected exit {result.returncode}. {result.stderr} {result.stdout}"
            )
        return result.stdout

    def commit(label: str) -> str:
        run(git, "add", "orders")
        run(
            git,
            "-c",
            "user.name=Example",
            "-c",
            "user.email=demo@example.invalid",
            "commit",
            "-qm",
            label,
        )
        return run(git, "rev-parse", "HEAD").strip()

    run(git, "init", "-q")
    run(
        *cli,
        "init",
        "-p",
        "orders",
        "--executor",
        "kafka_streams",
        "--runner-image",
        "sha256:" + "0" * 64,
    )
    project = root / "orders"
    manifest = project / "stream_project.yml"
    declarations = yaml.safe_load(manifest.read_bytes())
    if external:
        raw = declarations["models"].pop(0)
        source = {
            "name": raw["name"],
            "ownership": {"mode": "external"},
            "topic": raw["topic"]["name"],
            "columns": raw["columns"],
        }
        (project / "sources/imported.kafka.yml").write_text(yaml.safe_dump({"sources": [source]}))
        sql = declarations["models"][0]["sql"]
        declarations["models"][0]["sql"] = sql.replace('ref("raw_orders")', 'source("raw_orders")')
        manifest.write_text(yaml.safe_dump(declarations))
    base = commit("Inclusive threshold")
    manifest.write_text(manifest.read_text().replace("amount >= 100", "amount > 100"))
    head = commit("Exclusive threshold")
    args = ["diff", "-p", "orders", "--base", base, "--head", head]
    static = run(*cli, "-o", "json", *args)
    report = json.loads(static)["data"]
    assert report["kind"] == "declared_git"
    assert report["version"] == 1
    assert report["base"] == base
    assert report["head"] == head
    assert report["declarations"]["changes"][0]["fields"] == ["sql"]
    assert {i["owner"] for i in report["declarations"]["impacts"]} == {"payments-team"}
    assert "fraud_app" in run(*cli, *args, "--markdown", "--fail-on", "breaking")
    (root / "report.json").write_text(static)
    refused = run(*cli, "-o", "json", "apply", "-p", "orders", "--plan", "report.json", expected=1)
    assert json.loads(refused)["errors"][0]["code"] == "E408_PLAN_FILE_INVALID"
    if runner:
        args.extend(
            [
                "--model",
                "eligible_orders",
                "--runner-dir",
                str(runner),
                "--events",
                "orders/sample_events.jsonl",
            ]
        )
        result = run(*cli, "-o", "json", *args, "--fail-on", "output-change", expected=3)
        observed = json.loads(result)["data"]["replay"]
        assert observed["fixtures"]["removed"] == []
        assert observed["fixtures"]["emitted_before"] == observed["fixtures"]["emitted_after"] == 1
        assert len(observed["generated"]["removed"]) == 1
        assert observed["output_schema_changed"] is False
    data = yaml.safe_load(manifest.read_bytes())
    data["models"][-1]["columns"].pop()
    manifest.write_text(yaml.safe_dump(data))
    commit("Remove amount from output declaration")
    violation = run(
        *cli,
        "-o",
        "json",
        "diff",
        "-p",
        "orders",
        "--base",
        head,
        "--head",
        "HEAD",
        "--fail-on",
        "breaking",
        expected=3,
    )
    assert (
        json.loads(violation)["data"]["declarations"]["breakages"][0]["issue"]["column"] == "amount"
    )
    # Review the exact pair even after a later commit and an invalid local edit.
    manifest.write_text("invalid: [")
    assert run(*cli, "-o", "json", *args[:7]) == static
    assert not (project / ".streamt").exists()
    return run(*cli, *args)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--runner-dir", type=Path, help="Trusted built Kafka Streams target for Java replay"
    )
    parser.add_argument(
        "--external", action="store_true", help="Start from a declared external input"
    )
    options = parser.parse_args()
    with TemporaryDirectory() as directory:
        target = options.runner_dir.resolve() if options.runner_dir else None
        sys.stdout.write(demonstrate(Path(directory), target, external=options.external))
