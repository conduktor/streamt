"""Compare the Kafka Streams starter's filter on fixed synthetic events."""

import argparse
import json
import subprocess
import sys
from pathlib import Path
from tempfile import TemporaryDirectory

from streamt.compiler import Compiler
from streamt.compiler.kafka_streams import output_schema
from streamt.core.parser import ProjectParser
from streamt.review.replay import run_java
from streamt.templates import create_kafka_streams_starter

HERE = Path(__file__).resolve().parent
TARGET = HERE.parents[1] / "runtimes/kafka-streams/target"


def compare(before: int, after: int) -> str:
    with TemporaryDirectory(dir=HERE) as tmp:
        root = Path(tmp)
        create_kafka_streams_starter(
            root,
            name="orders",
            runner_image="sha256:" + "0" * 64,
            kafka="localhost:9092",
            kafka_internal="broker:19092",
            docker_network=None,
            initial_offset=None,
            dry_run=False,
            force=False,
        )
        project = ProjectParser(root).parse()
        records = (root / "sample_events.jsonl").read_text(encoding="utf-8").splitlines()
        records.extend(
            json.dumps({"id": f"paid-{amount}", "amount": amount, "paid": True})
            for amount in (199, 200, 250)
        )
        model = project.get_model("eligible_orders")
        if not model or not model.sql or model.sql.count("amount >= 100") != 1:
            raise ValueError("Expected one amount threshold in the eligible_orders starter SQL.")
        (app,) = [
            app for app in project.exposures if any(c.ref == model.name for c in app.consumes)
        ]
        sql = model.sql
        plans = []
        for threshold in (before, after):
            model.sql = sql.replace("amount >= 100", f"amount >= {threshold}")
            (job,) = Compiler(project).compile(dry_run=True).artifacts["kafka_streams_jobs"]
            plans.append(job["plan"])
        if output_schema(plans[0]) != output_schema(plans[1]):
            raise ValueError("The comparison requires identical output schemas.")

    outcomes = run_java(TARGET, *plans, [r.encode() for r in records])
    groups = {name: [] for name in ("Removed", "Added", "Retained", "Excluded by both")}
    for row, outcome in zip(records, outcomes, strict=True):
        groups["Excluded by both" if outcome == "excluded" else outcome.title()].append(
            json.loads(row)["id"]
        )
    retained = len(groups["Retained"])
    old_count = retained + len(groups["Removed"])
    new_count = retained + len(groups["Added"])
    return "\n".join(
        [
            f"{model.name} | amount >= {before} -> >= {after} | unchanged output schema",
            f"Declared consumer: {app.name} (owner: {app.owner})",
            f"Emitted {old_count} -> {new_count} of {len(records)} synthetic inputs | offline only",
            *(f"{name}: {', '.join(ids) or '-'}" for name, ids in groups.items()),
        ]
    )


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--before", type=int, default=100)
    parser.add_argument("--after", type=int, default=200)
    args = parser.parse_args()
    if not all(0 <= n < 2**63 for n in (args.before, args.after)):
        parser.error("Thresholds must be non-negative BIGINT values.")
    try:
        sys.stdout.write(compare(args.before, args.after) + "\n")
    except (OSError, RuntimeError, ValueError, subprocess.SubprocessError) as error:
        sys.exit(f"Filter comparison failed: {error}")
