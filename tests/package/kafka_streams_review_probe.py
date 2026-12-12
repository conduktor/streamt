"""Check Git replay predictions against committed Kafka records in both directions.

Use a trusted local runner image and matching Maven target. Only the temporary
starter is committed. The Git report is produced before each reviewed update.
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import platform
import runpy
import shutil
import subprocess
import sys
import time
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

from confluent_kafka import Consumer, KafkaError, Producer, TopicPartition

import streamt
from streamt.compiler import Compiler
from streamt.core.parser import ProjectParser
from streamt.deployer.kafka_streams_progress import KafkaStreamsProgressError
from streamt.deployer.plan_file import ReviewedPlanFile

Records = dict[int, dict[str, object]]
PARTITIONS = 3
CASES = (
    (99, True),
    (100, True),
    (101, True),
    (150, True),
    (199, True),
    (200, True),
    (201, True),
    (250, True),
    (200, False),
    (None, True),
    (180, False),
    (-1, True),
    (2**63 - 1, True),
    (0, True),
    (1099, True),
    (299, True),
    (305, True),
    (275, True),
)


def _git(repo: Path, *args: str) -> str:
    return subprocess.check_output(
        [
            "git",
            "-c",
            "user.name=Streamt Test",
            "-c",
            "user.email=test@example.org",
            "-c",
            f"core.hooksPath={os.devnull}",
            *args,
        ],
        cwd=repo,
        env={
            "PATH": os.environ["PATH"],
            "GIT_CONFIG_NOSYSTEM": "1",
            "GIT_CONFIG_GLOBAL": os.devnull,
            "GIT_ALLOW_PROTOCOL": "",
        },
        text=True,
    ).strip()


def _commit(repo: Path, starter: str, threshold: int) -> str:
    assert starter.count("amount >= 100") == 1
    (repo / "stream_project.yml").write_text(
        starter.replace("amount >= 100", f"amount >= {threshold}")
    )
    _git(repo, "add", "--", "stream_project.yml")
    _git(repo, "commit", "-qm", f"Set paid threshold to {threshold}")
    return _git(repo, "rev-parse", "--verify", "HEAD")


def _review(
    journey: Any, repo: Path, target: Path, fixture: Path, base: str, head: str
) -> dict[str, object]:
    args = [
        "diff",
        "--base",
        base,
        "--head",
        head,
        "--model",
        "eligible_orders",
        "--runner-dir",
        str(target),
        "--events",
        str(fixture),
    ]
    report = journey.command(repo, *args)
    assert (report["base"], report["head"]) == (base, head)
    assert report["replay"]["output_schema_changed"] is False
    assert report["declarations"]["breakages"] == []
    assert any(
        effect["owner"] == "payments-team" and effect["path"][-1].endswith(":fraud_app")
        for effect in report["declarations"]["impacts"]
    )
    # Journey.command expects exit 0 or 1. This policy must exit 3.
    isolated = ["-I"] if journey.mode == "installed" else []
    gate = subprocess.run(
        [
            sys.executable,
            *isolated,
            "-m",
            "streamt",
            "-o",
            "json",
            *args,
            "--fail-on",
            "output-change",
            "-p",
            str(repo),
        ],
        cwd=journey.root,
        env=journey.cli_environment,
        timeout=60,
        capture_output=True,
        text=True,
        check=False,
    )
    (journey.root / f"gate-{head}.json").write_text(gate.stdout)
    assert gate.returncode == 3, gate
    data = json.loads(gate.stdout)["data"]
    assert data["rejected_by"] == ["output-change"]
    assert data["replay"] == report["replay"]
    fixtures = report["replay"]["fixtures"]
    assert isinstance(fixtures, dict)
    return fixtures


def _progress(journey: Any, job: dict[str, Any]) -> dict[str, object]:
    plan = job["plan"]
    current = journey.progress.observe(
        job["application_id"], plan["input_topic"], plan["output_topic"]
    )
    current.require_resumable()
    assert len(current.partitions) == PARTITIONS
    return {
        "cluster": current.cluster_id,
        "input": current.input_topic_id,
        "output": current.output_topic_id,
        "offsets": [p.committed for p in sorted(current.partitions, key=lambda p: p.partition)],
    }


def _read_committed(journey: Any, topic: str, starts: list[int]) -> tuple[Records, list[int]]:
    """Read the batch through EOF on every partition, including transaction markers."""
    consumer = Consumer(
        {
            "bootstrap.servers": journey.bootstrap,
            "group.id": "review-" + journey.token,
            "isolation.level": "read_committed",
            "enable.auto.commit": False,
            "enable.partition.eof": True,
            "auto.offset.reset": "error",
        }
    )

    def watermarks() -> list[int]:
        return [
            consumer.get_watermark_offsets(TopicPartition(topic, p), timeout=10)[1]
            for p in range(PARTITIONS)
        ]

    output: Records = {}
    try:
        highs = watermarks()
        consumer.assign([TopicPartition(topic, p, start) for p, start in enumerate(starts)])
        eof: set[int] = set()
        seen: set[int] = set()
        deadline = time.monotonic() + 45
        while len(eof) < PARTITIONS and time.monotonic() < deadline:
            message = consumer.poll(0.5)
            if message is None:
                continue
            p, offset = message.partition(), message.offset()
            assert p is not None
            assert offset is not None
            error = message.error()
            if error is not None:
                assert error.code() == KafkaError._PARTITION_EOF, error
                if offset >= highs[p]:
                    eof.add(p)
                continue
            assert starts[p] <= offset < highs[p]
            seen.add(p)
            key, value = message.key(), message.value()
            assert key is not None
            assert value is not None
            line = int(key)
            assert key == str(line).encode()
            assert line not in output, f"Duplicate output for fixture line {line}"
            output[line] = json.loads(value)
        assert eof == set(range(PARTITIONS)), (eof, starts, highs)
        assert seen == eof
        assert highs == watermarks()
        return output, highs
    finally:
        consumer.close()


def _batch(
    journey: Any,
    job: dict[str, Any],
    lines: list[bytes],
    threshold: int,
    index: int,
    starts: list[int],
) -> tuple[Records, list[int]]:
    # Always send the exact same bytes. The key carries the 1-based line ID
    # independently of the application payload and cross-partition ordering.
    assert len(lines) % PARTITIONS == 0
    producer = Producer({"bootstrap.servers": journey.bootstrap, "enable.idempotence": True})
    delivered: list[object] = []
    for i, line in enumerate(lines):
        producer.produce(
            job["plan"]["input_topic"],
            partition=i % PARTITIONS,
            key=str(i + 1).encode(),
            value=line,
            on_delivery=lambda error, _message: delivered.append(error),
        )
    assert producer.flush(15) == 0
    assert delivered == [None] * len(lines)
    # Observe input progress first so that the output watermarks cover this batch.
    goal = [index * len(lines) // PARTITIONS] * PARTITIONS
    deadline = time.monotonic() + 60
    while time.monotonic() < deadline:
        time.sleep(0.25)
        try:
            state = _progress(journey, job)
        except KafkaStreamsProgressError:
            continue
        if state["offsets"] == goal:
            break
    else:
        raise AssertionError(f"Committed offsets did not reach {goal}")
    records, highs = _read_committed(journey, job["plan"]["output_topic"], starts)
    # Independent check of payloads, including IDs, projection and null behavior.
    assert records == {
        i: {"id": f"line-{i}", "amount": amount}
        for i, (amount, paid) in enumerate(CASES, 1)
        if paid and amount is not None and amount >= threshold
    }
    journey.evidence["batches"].append(
        {
            "threshold": threshold,
            "input": state,
            "output_high_watermarks": highs,
            "read_committed": records,
        }
    )
    journey.save()
    return records, highs


def _healthy_container(journey: Any, repo: Path) -> str:
    status = journey.command(repo, "status", "--health")["kafka_streams_jobs"]
    assert len(status) == 1
    assert status[0]["status"] == "running"
    container = status[0]["container_id"]
    assert isinstance(container, str)
    return container


def _replace(journey: Any, repo: Path, head: str, previous: str, saved: dict[str, object]) -> str:
    path = journey.root / f"reviewed-{head}.json"
    plan = journey.command(repo, "plan", "--out", str(path))
    assert plan["plan_format_version"] == 6
    assert plan["kafka_streams_replacement"]["requires_plan_file"]
    reviewed = ReviewedPlanFile.load(path)
    assert reviewed.checksum == plan["plan_checksum"]
    assert len(reviewed.actions) == 1
    evidence = reviewed.actions[0].kafka_streams_evidence
    assert evidence is not None
    assert evidence.prior_container_id == previous
    assert [p.committed for p in evidence.progress.partitions] == saved["offsets"]
    result = journey.command(repo, "apply", "--plan", str(path), "--runner-timeout", "120")
    assert result["committed"]
    new = _healthy_container(journey, repo)
    assert new != previous
    return new


def _exercise(journey: Any, target: Path) -> None:
    repo = journey.root / "orders"
    repo.mkdir()
    fixture = journey.root / "fixture.jsonl"
    lines = [
        json.dumps(
            {"id": f"line-{i}", "amount": amount, "paid": paid}, separators=(",", ":")
        ).encode()
        for i, (amount, paid) in enumerate(CASES, 1)
    ]
    fixture.write_bytes(b"\n".join(lines) + b"\n")
    journey.command(
        repo,
        "init",
        "--project-name",
        "proof-" + journey.token,
        "--executor",
        "kafka_streams",
        "--runner-image",
        journey.image,
        "--kafka",
        journey.bootstrap,
        "--kafka-internal",
        "broker:19092",
        "--docker-network",
        journey.network,
        "--initial-offset",
        "earliest",
        offline=True,
    )
    starter = (repo / "stream_project.yml").read_text()
    assert starter.count("partitions: 1") == 2
    starter = starter.replace("partitions: 1", f"partitions: {PARTITIONS}")
    _git(repo, "init", "-q", "-b", "main")
    base = _commit(repo, starter, 100)
    manifest = Compiler(ProjectParser(repo).parse()).compile(dry_run=True)
    (job,) = manifest.artifacts["kafka_streams_jobs"]
    assert isinstance(job["plan"], dict)
    journey.applications.append(job["application_id"])
    assert journey.command(repo, "plan")["creates"] == 3
    assert journey.command(repo, "apply")["committed"]
    container = _healthy_container(journey, repo)
    topics = journey.admin.list_topics(timeout=10).topics
    for key in ("input_topic", "output_topic"):
        assert len(topics[job["plan"][key]].partitions) == PARTITIONS
    previous, starts = _batch(journey, job, lines, 100, 1, [0] * PARTITIONS)
    for index, threshold in enumerate((200, 100), 2):
        head = _commit(repo, starter, threshold)
        saved = _progress(journey, job)
        predicted = _review(journey, repo, target, fixture, base, head)
        assert _progress(journey, job) == saved
        container = _replace(journey, repo, head, container, saved)
        assert _progress(journey, job) == saved
        current, starts = _batch(journey, job, lines, threshold, index, starts)
        observed = {
            "total": len(lines),
            "emitted_before": len(previous),
            "emitted_after": len(current),
            "removed": sorted(previous.keys() - current.keys()),
            "added": sorted(current.keys() - previous.keys()),
            "changed": sorted(
                i for i in previous.keys() & current.keys() if previous[i] != current[i]
            ),
        }
        assert predicted == observed, (predicted, observed)
        journey.evidence["matches"].append(observed)
        journey.save()
        assert not journey.command(repo, "plan")["has_changes"]
        previous, base = current, head


def _sha(path: Path) -> str:
    return hashlib.sha256(path.read_bytes()).hexdigest()


def _portable(journey: Any, target: Path) -> dict[str, object]:
    """Publish only the observed, portable subset. Keep local details in evidence.json."""
    evidence = journey.evidence
    assert evidence["cleanup"]["complete"]
    assert evidence["cleanup"]["term_only_no_force_or_stop_escalation"]
    return {
        "verification_version": 1,
        "date": datetime.now(timezone.utc).date().isoformat(),
        "scope": "One local plaintext broker, fresh managed topics and local state. Same JSONL batch per threshold. Only fixtures were sent to Kafka.",
        "mode": journey.mode,
        "python": platform.python_version(),
        "kafka_client": evidence["kafka_client_version"],
        "runner_image": journey.image,
        "broker_image": evidence["broker_image"],
        "harness_sha256": _sha(Path(__file__)),
        "fixture_sha256": _sha(journey.root / "fixture.jsonl"),
        "plan_class_sha256": _sha(target / "classes/dev/streamt/kstreams/Plan.class"),
        "compare_java_sha256": _sha(Path(streamt.__file__).parent / "review" / "Compare.java"),
        "input_and_output_partitions_each": PARTITIONS,
        "read_committed": [
            {
                "threshold": batch["threshold"],
                "committed_input_offsets": batch["input"]["offsets"],
                "emitted_lines": sorted(batch["read_committed"]),
            }
            for batch in evidence["batches"]
        ],
        "fixture_matches": evidence["matches"],
        "output_schema_unchanged": True,
        "fail_on_output_change_exit_code": 3,
        "reviewed_replacements_preserved_positions_and_topic_ids": True,
        "cleanup_verified": True,
    }


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--checkout", type=Path, required=True)
    parser.add_argument("--mode", choices=["source", "installed"], required=True)
    parser.add_argument("--image", required=True, help="Local runner image ID")
    parser.add_argument("--evidence-dir", type=Path, required=True)
    parser.add_argument("--runner-dir", type=Path, help="Trusted built runner target")
    args = parser.parse_args()
    if not __debug__:
        parser.error("The acceptance probe requires Python assertions.")
    os.umask(0o077)
    target = (args.runner_dir or args.checkout / "runtimes/kafka-streams/target").resolve()
    if (
        not (target / "classes/dev/streamt/kstreams/Plan.class").is_file()
        or not (target / "lib").is_dir()
    ):
        parser.error("Build the trusted Maven runner before running this probe.")
    if not shutil.which("git") or not shutil.which("java"):
        parser.error("The probe needs Git and a JDK.")
    helpers = Path(__file__).resolve().parent
    journey_type = runpy.run_path(str(helpers / "kafka_streams_journey.py"))["Journey"]
    cleanup = runpy.run_path(str(helpers / "kafka_streams_replacement_executor_probe.py"))[
        "cleanup_without_force"
    ]
    journey = journey_type(args.checkout, args.mode, args.image, args.evidence_dir)
    journey.evidence.update(
        {
            "scope": "Git replay predictions versus Kafka across two reviewed updates",
            "matches": [],
            "batches": [],
            "accepted": False,
        }
    )
    try:
        journey.setup()
        _exercise(journey, target)
        assert journey.evidence["source_hashes_before"] == journey.source_hashes()
    finally:
        cleanup(journey)
    output = journey.root / "review.json"
    output.write_text(json.dumps(_portable(journey, target), indent=2) + "\n")
    journey.evidence["accepted"] = True
    journey.save()
    print(f"Git replay matched committed Kafka outputs in both directions. Summary: {output}")


if __name__ == "__main__":
    main()
