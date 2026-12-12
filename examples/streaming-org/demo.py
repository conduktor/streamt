#!/usr/bin/env python3
"""Review two independent proposals. Each uses a disposable, two-commit Git repository."""

import argparse
import os
import shutil
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

HERE = Path(__file__).resolve().parent


def review(
    title: str,
    file: str,
    before: str,
    after: str,
    *,
    expected_exit: int,
    replay: list[str],
) -> None:
    with TemporaryDirectory(prefix="streamt-org-") as tmp:
        root = Path(tmp)
        # Do not inherit a surrounding repository's GIT_DIR, index, hooks or user config.
        env = {name: os.environ[name] for name in ("PATH", "JAVA_HOME") if name in os.environ}
        env.update(HOME=tmp, GIT_CONFIG_NOSYSTEM="1", GIT_CONFIG_GLOBAL=os.devnull)
        git_executable = shutil.which("git")
        if not git_executable:
            raise SystemExit("Install Git with --no-lazy-fetch support.")

        def git(*args: str) -> None:
            subprocess.run(  # noqa: S603
                [
                    git_executable,
                    "-c",
                    "user.name=Demo",
                    "-c",
                    "user.email=demo@example.invalid",
                    *args,
                ],
                cwd=root,
                env=env,
                check=True,
            )

        git("init", "--quiet", "--template=")
        for directory in ("", "sources", "models", "exposures", "tests"):
            (root / directory).mkdir(exist_ok=True)
            for source in (HERE / directory).glob("*.yml"):
                (root / directory / source.name).write_bytes(source.read_bytes())
        git("add", ".")
        git("commit", "--quiet", "-m", "Declare payment and inventory flows")

        target = root / file
        original = target.read_text(encoding="utf-8")
        if original.count(before) != 1:
            raise SystemExit(f"Expected one matching declaration in {file}.")
        target.write_text(original.replace(before, after), encoding="utf-8")
        git("commit", "--quiet", "-am", title)

        sys.stdout.write(f"\n{title}\n")
        sys.stdout.flush()
        result = subprocess.run(  # noqa: S603
            [
                sys.executable,
                "-I",
                "-m",
                "streamt",
                "diff",
                "--base",
                "HEAD~1",
                "--head",
                "HEAD",
                "--fail-on",
                "breaking",
                *replay,
            ],
            cwd=root,
            env=env,
            check=False,
        )
        if result.returncode != expected_exit:
            raise SystemExit(f"Expected exit {expected_exit}, got {result.returncode}.")


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--runner-dir", type=Path, help="Trusted Kafka Streams Java build directory"
    )
    args = parser.parse_args()
    replay = []
    if args.runner_dir:
        replay = [
            "--model",
            "review_candidates",
            "--runner-dir",
            str(args.runner_dir.resolve()),
            "--events",
            str(HERE / "payments.jsonl"),
        ]
    review(
        "Payments raises the review threshold from USD 100 to USD 200",
        "models/payments.yml",
        "amount_cents >= 10000",
        "amount_cents >= 20000",
        expected_exit=0,
        replay=replay,
    )
    review(
        "Risk removes a field used by Operations",
        "sources/risk.yml",
        "      - {name: reason_code, type: STRING, required: true}\n",
        "",
        expected_exit=3,
        replay=[],
    )
    sys.stdout.write(
        "\nBoth checks behaved as expected. Only the second proposal broke a declared contract.\n"
    )


if __name__ == "__main__":
    main()
