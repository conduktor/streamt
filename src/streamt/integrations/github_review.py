"""Publish the offline Git diff to a GitHub job summary, without creating a plan."""

from __future__ import annotations

import os
import subprocess
import sys
from collections.abc import Mapping
from pathlib import Path

_MAX_SUMMARY_BYTES = 1024 * 1024


def review_argv(environ: Mapping[str, str]) -> list[str]:
    """Require an explicit review request even when a workflow misconfigures the mode."""
    base = environ["STREAMT_ACTION_BASE"]
    head = environ["STREAMT_ACTION_HEAD"]
    environment = environ.get("STREAMT_ACTION_ENVIRONMENT", "")
    policy = environ.get("STREAMT_ACTION_FAIL_ON", "")
    policies = [p.strip() for p in policy.split(",")] if policy else []
    project = environ.get("STREAMT_ACTION_PROJECT_DIRECTORY", ".")
    if (
        environ["STREAMT_ACTION_MODE"] != "review"
        or not base.strip()
        or not head.strip()
        or not project
        or set(policies) - {"breaking", "unowned", "untested"}
        or any(not value.isprintable() for value in (base, head, environment, project))
    ):
        raise ValueError("Invalid Git review inputs")

    workspace = Path(environ["GITHUB_WORKSPACE"]).resolve(strict=True)
    directory = workspace / project
    # A removed project can be absent from the checkout. Never follow a
    # workspace symlink to a different project for the comparison.
    if (
        not workspace.is_dir()
        or not directory.is_relative_to(workspace)
        or directory != directory.resolve()
    ):
        raise ValueError("Invalid Git review directory")

    argv = [
        sys.executable,
        "-I",
        "-m",
        "streamt",
        "diff",
        "-p",
        str(directory),
        "--base",
        base,
        "--head",
        head,
        "--markdown",
    ]
    if environment:
        argv.extend(["--env", environment])
    for policy in policies:
        argv.extend(["--fail-on", policy])
    return argv


def main() -> int:
    """Never forward arbitrary CLI diagnostics as runner commands or summary text."""
    try:
        argv = review_argv(os.environ)
        summary = Path(os.environ["GITHUB_STEP_SUMMARY"])
        if not summary.is_absolute() or summary.is_symlink():
            raise ValueError("Invalid GitHub summary path")
    except (KeyError, OSError, RuntimeError, ValueError):
        sys.stderr.write(
            "Check mode=review, base, head, project-directory and the optional fail-on policies.\n"
        )
        return 1

    try:
        result = subprocess.run(  # noqa: S603 - fixed executable and arguments, no shell
            argv,
            stdin=subprocess.DEVNULL,
            stdout=subprocess.PIPE,
            stderr=subprocess.DEVNULL,
            timeout=120,
            check=False,
        )
        # Exit 3 carries a complete report even when the policy rejects the change.
        if result.returncode not in {0, 3} or not result.stdout.strip():
            sys.stderr.write(
                "Git review failed. Check that both commits are available locally "
                "and run streamt diff with the same refs for details.\n"
            )
            return 1
        with summary.open("ab") as handle:
            if handle.tell() + len(result.stdout) > _MAX_SUMMARY_BYTES:
                sys.stderr.write("Git review exceeds the GitHub job summary size limit.\n")
                return 1
            handle.write(result.stdout)
        return result.returncode
    except (OSError, subprocess.TimeoutExpired, ValueError):
        sys.stderr.write("Could not run Git review or publish the job summary.\n")
        return 1


if __name__ == "__main__":
    raise SystemExit(main())
