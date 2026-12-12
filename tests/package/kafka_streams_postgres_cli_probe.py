"""Real fresh-topology CLI replacement using a disposable PostgreSQL v2 store.

A controlled worker loses a successful Docker-create acknowledgement. Separate
workers inspect, resume and recheck the same receipt. No existing database,
import, process crash or PostgreSQL commit failure is part of this proof.
"""

from __future__ import annotations

import argparse
import json
import os
import runpy
import secrets
import time
from contextlib import contextmanager
from pathlib import Path
from unittest.mock import patch

import psycopg
import yaml
from confluent_kafka import libversion
from psycopg import sql
from psycopg.conninfo import make_conninfo

from streamt.compiler import Compiler
from streamt.core.parser import ProjectParser
from streamt.deployer.kafka_streams import KafkaStreamsDeployer
from streamt.deployer.kafka_streams_replacement_observer import KafkaStreamsReplacementObserver
from streamt.deployer.plan_file import ReviewedPlanFile
from streamt.deployer.postgres_state_backend import PrivatePostgresStateReadBackend
from streamt.deployer.state_backend import StateAddress

POSTGRES = "postgres@sha256:96d56f7f57c6aacd1fcb908bc83b345ec5f83231ee486dd66a1baadce274db88"
OWNER_DSN, WRITER_DSN, WRITER_ROLE = "PROBE_OWNER_DSN", "PROBE_WRITER_DSN", "PROBE_WRITER_ROLE"
PHASES = ("apply_lost_create", "status_pending", "resume", "status_completed", "retry_completed")
PUBLIC = runpy.run_path(str(Path(__file__).with_name("kafka_streams_public_cli_probe.py")))
JOURNEY = PUBLIC["helper"]("kafka_streams_journey.py")
EXECUTOR = PUBLIC["helper"]("kafka_streams_replacement_executor_probe.py")


@contextmanager
def postgres_fixture(journey, image):
    """Use a random loopback port, fresh credentials and an owned ephemeral PGDATA."""
    label = JOURNEY["OWNER_LABEL"]
    name = journey.network + "-postgres"
    password = secrets.token_hex(24)
    create = ["docker", "container", "create", "--pull=never", "--name", name,
              "--network", journey.network_id, "--label", f"{label}={journey.token}",
              "--publish", "127.0.0.1::5432", "--tmpfs", "/var/lib/postgresql",
              "--env", "POSTGRES_PASSWORD", image]
    identity = journey.run(create, env={**journey.environment, "POSTGRES_PASSWORD": password}).stdout.strip()
    try:
        journey.docker("container", "start", identity)
        endpoint = journey.docker("container", "port", identity, "5432/tcp")
        host, port = endpoint.split(":")
        assert host == "127.0.0.1"
        assert port.isdigit()
        base = make_conninfo(host=host, port=port, dbname="postgres", connect_timeout=3, sslmode="disable")
        deadline = time.monotonic() + 60
        while True:
            try:
                admin = psycopg.connect(base, user="postgres", password=password, autocommit=True)
                break
            except psycopg.OperationalError:
                if time.monotonic() >= deadline:
                    raise RuntimeError("Disposable PostgreSQL readiness timed out") from None
                time.sleep(0.5)
        with admin:
            version = admin.execute("SHOW server_version").fetchone()[0]
            assert version.split()[0] == "18.4"
            journey.evidence["postgres"] = {"image": image, "version": version, "id": identity}
            credentials = {}
            for role in ("probe_owner", "probe_writer"):
                secret = secrets.token_hex(24)
                admin.execute(sql.SQL("CREATE ROLE {} LOGIN NOINHERIT PASSWORD {}").format(
                    sql.Identifier(role), sql.Literal(secret)))
                credentials[role] = make_conninfo(base, user=role, password=secret)
            admin.execute("GRANT CREATE ON DATABASE postgres TO probe_owner")
        yield credentials
    finally:
        details = json.loads(journey.docker("container", "inspect", identity))[0]
        assert details["Id"] == identity
        assert details["Name"] == "/" + name
        assert details["Config"]["Labels"][label] == journey.token
        assert details["Config"]["Image"] == image
        volumes = {mount["Name"] for mount in details["Mounts"] if mount["Type"] == "volume"}
        if details["State"]["Running"]:
            journey.docker("container", "kill", "--signal=TERM", identity)
            journey.docker("container", "wait", identity, timeout=45)
        journey.docker("container", "rm", "-v", identity)
        assert not journey.docker("container", "ls", "-aq", "--filter", f"id={identity}")
        assert volumes.isdisjoint(journey.docker("volume", "ls", "-q").split())
        journey.evidence["postgres_cleanup_verified"] = True


def bootstrap(journey, credentials):
    directory = journey.root / "fresh"
    directory.mkdir()
    name = f"journey-fresh-{journey.token}"
    journey.command(directory, "init", "--project-name", name, "--executor", "kafka_streams",
                    "--runner-image", journey.image, "--kafka", journey.bootstrap,
                    "--kafka-internal", "broker:19092", "--docker-network", journey.network,
                    "--initial-offset", "earliest", offline=True)
    project_file = directory / "stream_project.yml"
    config = yaml.safe_load(project_file.read_text())
    config["deployment_state"] = {
        "backend": "postgres", "namespace": "fixture",
        "postgres": {"dsn_env": OWNER_DSN, "writer_role_env": WRITER_ROLE,
                     "writer_dsn_env": WRITER_DSN, "schema": "streamt"},
    }
    project_file.write_text(yaml.safe_dump(config, sort_keys=False))
    journey.cli_environment.update({OWNER_DSN: credentials["probe_owner"], WRITER_ROLE: "probe_writer"})

    def register(path, project):
        address = StateAddress("fixture", project, "default")
        return journey.command(path, "state", "init", "--confirm-project", project,
                               "--confirm-env", "default", "--confirm-address", address.uri)

    initialized = register(directory, name)
    assert initialized["outcome"] == "initialized"
    assert initialized["schema_version"] == 1
    other = journey.root / "unrelated"
    other.mkdir()
    (other / "stream_project.yml").write_text(yaml.safe_dump({**config, "project": {"name": "unrelated"}}))
    assert register(other, "unrelated")["outcome"] == "address_registered"
    migrated = journey.command(directory, "state", "migrate-postgres-v2", "--confirm-store-id",
                               initialized["store_id"], "--confirm-writer-role", "probe_writer")
    assert migrated["schema_version"] == 2
    assert migrated["outcome"] == "migrated"
    assert migrated["store_id"] == initialized["store_id"]
    journey.evidence["store_id"] = migrated["store_id"]
    del journey.cli_environment[OWNER_DSN], journey.cli_environment[WRITER_ROLE]
    journey.cli_environment[WRITER_DSN] = credentials["probe_writer"]
    return directory, name


def rows(db, project):
    """Include xmin so rewriting identical content is visible, even in the audit tables."""
    return {
        table: [dict(row, txid=xmin) for row, xmin in db.execute(
            sql.SQL("SELECT to_jsonb(t), xmin::text FROM streamt.{} t WHERE project = %s "
                    "ORDER BY 1").format(sql.Identifier(table)), (project,))]
        for table in ("state_addresses", "operation_control", "current_state",
                      "operation_history", "state_history")
    }


@contextmanager
def postgres_guard(active, proof, readonly):
    """Observe each real session lock and forbid DML during diagnosis and completed retry."""
    original = PrivatePostgresStateReadBackend.operation
    execute = psycopg.Cursor.execute
    writes = proof["sql_writes"] = []

    def guarded_execute(cursor, query, *args, **kwargs):
        rendered = query.as_string(cursor) if isinstance(query, sql.Composable) else str(query)
        verb = rendered.lstrip().split(maxsplit=1)[0].upper()
        if verb in {"INSERT", "UPDATE", "DELETE", "MERGE", "TRUNCATE"}:
            writes.append(verb)
            assert not readonly
        return execute(cursor, query, *args, **kwargs)

    @contextmanager
    def operation(backend, address):
        assert not active
        assert backend._require_v2_writer
        held = None
        try:
            with original(backend, address) as held:
                held.check_lock()
                proof["session_pid"] = held.backend_pid
                active.append(held)
                try:
                    yield held
                finally:
                    active.pop()
        finally:
            if held is not None:
                with psycopg.connect(os.environ[WRITER_DSN]) as db:
                    assert not db.execute("SELECT 1 FROM pg_locks WHERE locktype = 'advisory' "
                                          "AND pid = %s AND granted", (held.backend_pid,)).fetchall()
                proof["lock_contexts_exited"] += 1

    with patch.object(PrivatePostgresStateReadBackend, "operation", operation), \
            patch.object(psycopg.Cursor, "execute", guarded_execute):
        yield
    assert bool(writes) is not readonly
    assert proof["lock_contexts_exited"] == 1


def worker(args):
    phase, root = args.worker, args.fixture_root
    plan_path = root / "reviewed-fresh.json"
    reviewed = ReviewedPlanFile.load(plan_path)
    assert reviewed.format_version == 6
    proof = {"phase": phase, "worker_pid": os.getpid()}
    if phase == "apply_lost_create":
        command = ["apply", "--runner-timeout", "120"]
    else:
        command = ["state", "runner-status" if phase.startswith("status_") else "resume",
                   "--operation-id", args.operation_id]
        if command[1] == "resume":
            command.extend(["--timeout", "120"])
    command.extend(["--plan", str(plan_path), "--project-dir", str(root / "fresh")])
    with PUBLIC["command_guard"](phase, reviewed, args.operation_id, args.candidate_id, proof,
                                 backend_guard=postgres_guard):
        result = PUBLIC["invoke_cli"](command)
    payload = result["payload"]
    data = payload["data"]
    assert data["plan_checksum"] == reviewed.checksum
    assert proof["forbidden_write_attempts"] == []
    if phase == "apply_lost_create":
        assert result["exit_code"] == 1
        assert payload["status"] == "error"
        assert data["committed"] is None
        assert data["last_acknowledged_boundary"] == "old_removed"
        assert proof["injected_create_ack_loss"]
        assert len(proof["created_container_ids"]) == 1
        assert data["operation_id"] == proof["operation_id"]
        assert [write[1] for write in proof["docker_mutations"]] == ["kill", "rm", "create"]
    else:
        assert result["exit_code"] == 0
        assert payload["status"] == "ok"
        assert data["operation_id"] == args.operation_id
        assert data["read_only"] is (phase != "resume")
        expected = [["container", "start", args.candidate_id]] if phase == "resume" else []
        assert proof["docker_mutations"] == expected
        if phase == "status_pending":
            assert data["status"] == "pending"
            assert data["resumable"]
            assert data["committed"] is False
            assert data["next_step"] == "record_replacement_created"
        else:
            assert data["status"] == "completed"
            assert data["committed"] is True
    proof["worker_exit_controlled_after_lock_release"] = True
    (root / f"worker-fresh-{phase}.json").write_text(json.dumps(proof, indent=2))


def history(snapshot, operation_id):
    return sorted((row for row in snapshot["operation_history"] if row["operation_id"] == operation_id),
                  key=lambda row: row["event_index"])


def prove(journey, directory, name, db):
    other = rows(db, "unrelated")
    assert len(other["state_addresses"]) == len(other["operation_control"]) == 1
    project = ProjectParser(directory).parse()
    manifest = Compiler(project).compile(dry_run=True)
    job, = manifest.artifacts["kafka_streams_jobs"]
    app = job["application_id"]
    journey.applications.append(app)
    create = journey.root / "reviewed-create.json"
    planned = journey.command(directory, "plan", "--out", str(create))
    assert planned["creates"] == 3
    assert not planned["is_apply_blocked"]
    applied = journey.command(directory, "apply", "--plan", str(create))
    assert applied["committed"]
    assert applied["plan_checksum"] == planned["plan_checksum"]
    before = rows(db, name)
    assert before["current_state"][0]["state_serial"] == applied["state_serial"] == 1
    journey.verify_records("fresh", app, job["plan"]["input_topic"], job["plan"]["output_topic"],
                           project.exposures[0].consumer_group)
    project_file = directory / "stream_project.yml"
    original = project_file.read_text()
    assert original.count("amount >= 100") == 1
    project_file.write_text(original.replace("amount >= 100", "amount >= 200"))
    plan_path = journey.root / "reviewed-fresh.json"
    update = journey.command(directory, "plan", "--out", str(plan_path))
    reviewed = ReviewedPlanFile.load(plan_path)
    assert reviewed.format_version == 6
    assert reviewed.checksum == update["plan_checksum"]
    action, = reviewed.actions
    evidence = action.kafka_streams_evidence
    assert evidence.application_id == app
    assert evidence.progress.partitions[0].committed == 5
    first = PUBLIC["run_worker"](journey, "fresh", "apply_lost_create", script=__file__)
    operation_id = first["operation_id"]
    candidate, = first["created_container_ids"]
    pending = rows(db, name)
    assert pending["current_state"] == before["current_state"]
    assert pending["operation_control"][0]["status"] == "recovery_required"
    incident = history(pending, operation_id)
    assert incident[-1]["event_kind"] == "recovery_required"
    for phase in PHASES[1:]:
        if phase != "resume":
            providers, durable = journey.provider_snapshot(), rows(db, name)
        PUBLIC["run_worker"](journey, "fresh", phase, script=__file__, operation_id=operation_id,
                             candidate_id=candidate)
        if phase != "resume":
            assert journey.provider_snapshot() == providers
            assert rows(db, name) == durable
        assert rows(db, "unrelated") == other
    for key in ("worker_pid", "session_pid"):
        assert len({worker[key] for worker in journey.evidence["public_workers"]}) == len(PHASES)
    final = rows(db, name)
    events = history(final, operation_id)
    kinds = [row["event_kind"] for row in events]
    assert events[:len(incident)] == incident
    assert kinds == ["intent", "progress_started", "progress_checkpoint", "progress_checkpoint",
                     "recovery_required", "operation_resumed", "progress_checkpoint",
                     "progress_completed", "succeeded"]
    current, = final["current_state"]
    control, = final["operation_control"]
    recorded, = (row for row in final["state_history"] if row["operation_id"] == operation_id)
    assert control["status"] == "clear"
    assert current["state_serial"] == recorded["state_serial"] == 2
    assert current["txid"] == control["txid"] == recorded["txid"] == events[-1]["txid"]
    backend = PrivatePostgresStateReadBackend(dsn=journey.cli_environment[WRITER_DSN], schema="streamt",
                                             lock_timeout_seconds=10, require_v2_writer=True)
    runtime = KafkaStreamsDeployer(project.runtime.kafka_streams, project.runtime.kafka, state_dir=directory / ".streamt")
    try:
        with backend.operation(StateAddress("fixture", name, "default")) as operation:
            snapshot = operation.observe()
            receipt = operation.completed_runner_receipt(snapshot, operation_id)
            assert receipt.control.intent.reviewed_plan_checksum == reviewed.checksum
            assert receipt.control.intent.actions == reviewed.actions
            assert receipt.control.progress[1].kafka_streams_checkpoint.exit_code == 143
            observed = KafkaStreamsReplacementObserver(runtime).observe(
                evidence, snapshot.state.state.resources[action.resource_id])
            assert observed.prior_container is None
            assert observed.candidate_container.ready
            assert observed.candidate_container.container_id == candidate
            assert observed.volume == evidence.volume
            assert observed.candidate_container.generation.operation_id == operation_id
            outputs, progress = EXECUTOR["verify_updated_records"](journey, runtime, evidence)
    finally:
        runtime.close()
    providers = journey.provider_snapshot()
    assert journey.command(directory, "plan")["has_changes"] is False
    assert journey.command(directory, "apply")["state_serial"] == 2
    assert journey.provider_snapshot() == providers
    assert rows(db, "unrelated") == other
    # An ordinary zero-action apply logs its own intent and success, unlike a receipt retry.
    noop = rows(db, name)
    assert noop["current_state"] == final["current_state"]
    assert noop["state_history"] == final["state_history"]
    assert history(noop, operation_id) == events
    assert len(noop["operation_history"]) == len(final["operation_history"]) + 2
    journey.evidence["cycle"] = {
        "operation_id": operation_id, "candidate_id": candidate, "application_id": app,
        "reviewed_format": 6, "reviewed_checksum": reviewed.checksum, "event_kinds": kinds,
        "serial_before": 1, "serial_after": 2, "atomic_completion_same_xmin": True,
        "committed_before": 5, "committed_after": progress.partitions[0].committed,
        "outputs": outputs, "volume_retained": True, "unrelated_address_unchanged": True,
        "final_noop_preserved_ownership_and_providers": True,
    }


def main():
    if not __debug__:
        raise RuntimeError("Acceptance requires Python assertions")
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--worker", choices=PHASES)
    parser.add_argument("--fixture-root", type=Path)
    parser.add_argument("--kind", choices=["fresh"])
    parser.add_argument("--operation-id")
    parser.add_argument("--candidate-id")
    parser.add_argument("--checkout", type=Path)
    parser.add_argument("--mode", choices=["source", "installed"])
    parser.add_argument("--image")
    parser.add_argument("--postgres-image", choices=[POSTGRES])
    parser.add_argument("--evidence-dir", type=Path)
    args = parser.parse_args()
    os.umask(0o077)
    if args.worker:
        return worker(args)
    if not all((args.checkout, args.mode, args.image, args.postgres_image, args.evidence_dir)):
        parser.error("Specify --checkout, --mode, --image, --postgres-image and --evidence-dir")
    for key in list(os.environ):
        if key.startswith("PG") or key in {OWNER_DSN, WRITER_DSN, WRITER_ROLE, "STREAMT_ENV"}:
            del os.environ[key]
    journey = JOURNEY["Journey"](args.checkout, args.mode, args.image, args.evidence_dir)
    journey.evidence.update({
        "scope": "Fresh topology with PostgreSQL v2, lost Docker-create ACK, status, resume and retry",
        "accepted": False, "psycopg": psycopg.__version__, "librdkafka": libversion()[0],
        "helper_sha256": {name: PUBLIC["digest"](Path(__file__).with_name(name)) for name in (
            "kafka_streams_journey.py", "kafka_streams_replacement_executor_probe.py",
            "kafka_streams_public_cli_probe.py", "kafka_streams_postgres_cli_probe.py")},
    })
    journey.docker("image", "inspect", "--format", "{{.Id}}", args.postgres_image)
    try:
        journey.setup()
        with postgres_fixture(journey, args.postgres_image) as credentials:
            directory, name = bootstrap(journey, credentials)
            with psycopg.connect(credentials["probe_owner"], autocommit=True) as db:
                prove(journey, directory, name, db)
    finally:
        EXECUTOR["cleanup_without_force"](journey)
    journey.evidence["source_hashes_after"] = journey.source_hashes()
    assert journey.evidence["source_hashes_before"] == journey.evidence["source_hashes_after"]
    journey.evidence["accepted"] = True
    journey.save()
    print(f"PostgreSQL v2 and Kafka CLI acceptance passed with cleanup: {journey.root}", flush=True)


if __name__ == "__main__":
    main()
