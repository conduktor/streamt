"""Review a proposed change in a disposable copy of the streaming-org example."""

from __future__ import annotations

import os
import shutil
import subprocess
from importlib.resources import files
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import TYPE_CHECKING

import click

from streamt.cli.helpers import make_formatter
from streamt.output import StructuredError
from streamt.review import ReviewError

if TYPE_CHECKING:
    from streamt.review.report import Report

_FILES = (
    "stream_project.yml",
    "payments.jsonl",
    "sources/checkout.yml",
    "sources/inventory.yml",
    "sources/risk.yml",
    "models/payments.yml",
    "tests/payments.yml",
    "exposures/inventory.yml",
    "exposures/operations.yml",
    "exposures/risk.yml",
)
_SCENARIOS = {
    "filter": (
        "Payments raises the review threshold from USD 100 to USD 200.",
        "models/payments.yml",
        b"amount_cents >= 10000",
        b"amount_cents >= 20000",
    ),
    "contract": (
        "Risk removes reason_code from the decisions that Operations consumes.",
        "sources/risk.yml",
        b"      - {name: reason_code, type: STRING, required: true}\n",
        b"",
    ),
}


def _baseline() -> dict[str, bytes]:
    """Read only the packaged example or its exact editable source location."""
    package = files("streamt")
    root = package.joinpath("_demo")
    if not root.is_dir() and isinstance(package, Path) and package.parent.name == "src":
        checkout = package.parent.parent
        if (checkout / "pyproject.toml").is_file():
            root = checkout / "examples" / "streaming-org"
    result = {}
    for name in _FILES:
        item = root
        for part in name.split("/"):
            if isinstance(item, Path) and item.is_symlink():
                raise ReviewError("The demo requires regular packaged files.")
            item = item.joinpath(part)
        if not item.is_file() or (isinstance(item, Path) and item.is_symlink()):
            raise ReviewError("The demo files are missing. Reinstall streamt.")
        result[name] = item.read_bytes()
    return result


def _write_new(directory: Path, baseline: dict[str, bytes]) -> None:
    directory.mkdir(mode=0o700, parents=True, exist_ok=False)
    for name, content in baseline.items():
        target = directory / name
        target.parent.mkdir(exist_ok=True)
        with target.open("xb") as output:
            output.write(content)


def _review(
    scenario: str,
    baseline: dict[str, bytes],
    fail_on: str | None,
    runner_dir: Path | None,
) -> Report:
    from streamt.review.report import review

    title, filename, before, after = _SCENARIOS[scenario]
    if baseline[filename].count(before) != 1:
        raise ReviewError("The demo does not match the packaged example. Reinstall streamt.")
    git = shutil.which("git")
    if not git:
        raise ReviewError("The demo requires Git with --no-lazy-fetch support.")

    with TemporaryDirectory(prefix="streamt-demo-") as tmp:
        root = Path(tmp).resolve() / "project"
        _write_new(root, baseline)
        # Pin both paths, the identity and dates. Ignore user hooks, credentials,
        # signing, Git templates, alternate indexes and any enclosing repository.
        env = {
            "PATH": os.defpath,
            "GIT_DIR": str(root / ".git"),
            "GIT_WORK_TREE": str(root),
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_ALLOW_PROTOCOL": "",
            "GIT_TERMINAL_PROMPT": "0",
            "GIT_AUTHOR_DATE": "2000-01-01T00:00:00Z",
            "GIT_COMMITTER_DATE": "2000-01-01T00:00:00Z",
        }

        def run(*args: str) -> None:
            subprocess.run(  # noqa: S603
                [
                    git,
                    "--no-lazy-fetch",
                    "-c",
                    f"core.hooksPath={os.devnull}",
                    "-c",
                    "user.name=streamt demo",
                    "-c",
                    "user.email=demo@example.invalid",
                    *args,
                ],
                cwd=root,
                env=env,
                stdin=subprocess.DEVNULL,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
                timeout=10,
                check=True,
            )

        run("init", "--quiet", "--template=", "--initial-branch=main")
        run("add", "--", *_FILES)
        run("commit", "-qm", "Declare payment and inventory flows")
        (root / filename).write_bytes(baseline[filename].replace(before, after))
        run("commit", "-qam", title)
        return review(
            root,
            "HEAD~1",
            "HEAD",
            environment=None,
            model="review_candidates" if runner_dir is not None else None,
            runner_dir=runner_dir,
            events=root / "payments.jsonl" if runner_dir is not None else None,
            fail_on=(fail_on,) if fail_on else (),
        )


@click.command("demo")
@click.option(
    "--scenario",
    type=click.Choice(list(_SCENARIOS)),
    default="filter",
    show_default=True,
    help="Raise a payment threshold or remove a required field.",
)
@click.option(
    "--fail-on", type=click.Choice(["breaking"]), help="Exit 3 for a new broken contract."
)
@click.option(
    "--runner-dir",
    type=click.Path(),
    help="Replay the filter on sample payments using a trusted Java runner build (JDK 17+).",
)
@click.option(
    "--write",
    type=click.Path(path_type=Path),
    help="Export the baseline into a new directory after an accepted review.",
)
@click.pass_context
def demo(
    ctx: click.Context,
    scenario: str,
    fail_on: str | None,
    runner_dir: str | None,
    write: Path | None,
) -> None:
    """Try a cross-team review in a temporary Git repository.

    Requires Git with --no-lazy-fetch support. Runs offline without a broker,
    credentials or Docker. Java is needed only for --runner-dir.
    """
    fmt = make_formatter(ctx, "demo")
    try:
        if runner_dir is not None:
            if scenario != "filter":
                raise ReviewError("--runner-dir is available only for the filter scenario.")
            if not runner_dir.strip():
                raise ReviewError("--runner-dir requires an explicit trusted runner build.")
        baseline = _baseline()
        report = _review(scenario, baseline, fail_on, Path(runner_dir) if runner_dir else None)
        exported = write is not None and not report.rejected_by
        if write is not None and exported:
            _write_new(write, baseline)
    except (ReviewError, OSError, subprocess.SubprocessError) as exc:
        if isinstance(exc, ReviewError):
            message = str(exc)
        elif isinstance(exc, FileExistsError):
            message = "Choose a new directory for --write. Nothing was overwritten."
        elif isinstance(exc, subprocess.SubprocessError):
            message = "Could not create the demo history. Check Git supports --no-lazy-fetch."
        else:
            message = "Could not read or write the demo files. Check directory permissions."
        fmt.add_error(StructuredError(code="DEMO_ERROR", message=message))
        if fmt.format == "text":
            click.echo(f"Error: {message}", err=True)
        fmt.flush()
        ctx.exit(1)

    summary = _SCENARIOS[scenario][0]
    if fmt.format == "json":
        data = report.data()
        data["demo"] = {"scenario": scenario, "summary": summary, "exported": exported}
        fmt.set_data(data)
        if report.rejected_by:
            fmt.add_error(
                StructuredError(
                    code="REVIEW_BLOCKED", message="Review policy rejected this change."
                )
            )
        fmt.flush()
    elif not fmt.quiet:
        click.echo(f"Offline demo · {summary}\n")
        click.echo(report.render(markdown=False))
        if report.replay and report.replay.fixtures.removed:
            lines = ", ".join(map(str, report.replay.fixtures.removed))
            click.echo(
                f"\nThe proposed filter removes payments.jsonl lines {lines} from Risk's input."
            )
        if exported:
            click.echo(
                "\nSaved the original project and sample payments. Run streamt validate --strict inside the new directory."
            )
        elif scenario == "filter":
            click.echo("\nTry streamt demo --scenario contract to see a required field disappear.")
    if report.rejected_by:
        ctx.exit(3)
