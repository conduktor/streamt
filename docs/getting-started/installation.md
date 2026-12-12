---
title: Installation
description: Install the streamt alpha from Git and review two example changes offline with Python and Git.
---

# Installation

This is a source prerelease. For the offline demo and Git review, use
Python 3.10–3.14, pip and Git with `--no-lazy-fetch` support on macOS or
Linux. The installation downloads dependencies. The demo runs locally
without a broker, Java, Docker or credentials.

## Install from a checkout

Run these commands from the root of a trusted
[streamt checkout](https://github.com/conduktor/streamt) containing the
`demo` command.

```bash
git --no-lazy-fetch --version
python3 -m venv .venv
source .venv/bin/activate
python -m pip install .
streamt --version
streamt demo
streamt demo --scenario contract
```

The first review names Payments, Risk and Operations. The second identifies
a field that Operations still needs. To see the effect of a blocking policy,
run `streamt demo --scenario contract --fail-on breaking`. Exit 3 is expected.
Then [review one of your own topics](first-review.md).

For CI, install a reviewed Git revision in a clean environment. Replace
`<trusted-commit-sha>` with its full published commit ID. Several development
revisions can share the same prerelease version.

```bash
python -m pip install "git+https://github.com/conduktor/streamt.git@<trusted-commit-sha>"
```

## Runtime Integrations

The base package currently includes the client dependencies used for Kafka,
Flink, Schema Registry, Kafka Connect, and Conduktor Gateway. Integration-
specific dependencies for PostgreSQL deployment-state administration are kept
in an optional extra:

```bash
python -m pip install "streamt[postgres] @ git+https://github.com/conduktor/streamt.git@<trusted-commit-sha>"
```

The base package continues to support local deployment state without Psycopg.
The PostgreSQL extra enables the bounded `streamt state status` reader, the
separately gated `state init` and `state migrate-postgres-v2` administrative
commands, the non-reserving `state lock-status` diagnostic, and ordinary
plan/apply/adopt plus reviewed recovery through an exact schema-v2 writer.
Version 1 remains administrative only.

Initialization requires an explicit DSN endpoint and a database identity that
can create the configured schema, or that already owns the configured empty
schema. TLS is required by default for non-loopback endpoints. streamt creates
no roles and grants no privileges: provision the initializer identity and any
status-only identity outside streamt. A status-only identity may have only
non-grantable `USAGE` on the schema and non-grantable `SELECT` on its state
tables or columns. `PUBLIC` access, mutating or grantable reader privileges, and
mixed schema/table ownership fail catalog verification.

Point ordinary commands, `state lock-status`, migration, and recovery directly
at one standalone primary server. Every pooler and proxy is unsupported,
including session-pooling endpoints, because advisory locks are
physical-session state and streamt cannot reliably detect that a DSN bypasses
a pooler. Every HA and failover topology is unsupported. The diagnostic needs no
role or grant beyond the permitted status-reader access and releases its
transaction-scoped probe before returning.

Do not activate PostgreSQL deployment state merely because installation
succeeds. First provision and test backups/restores, the reviewed recovery
workflow, restore-based rollback, and monitoring described in the
[PostgreSQL deployment-state guide](../guides/postgres-deployment-state.md).

## Development Installation

To develop streamt itself, use an editable install in your checkout's
virtual environment.

```bash
python -m pip install -e ".[dev]"
```

## Local Development Environment

To try live integrations, start the optional Docker Compose stack from the
repository root.

```bash
docker compose up -d
```

This starts:

| Service | Port | Description |
|---------|------|-------------|
| Kafka | 9092 | Message broker (KRaft mode) |
| Schema Registry | 8081 | Schema management |
| Kafka Connect | 8083 | Connector framework |
| Flink JobManager | 8082 | Flink dashboard |
| Flink SQL Gateway | 8084 | SQL submission endpoint |
| Conduktor Console | 8080 | Kafka UI (admin@localhost / Admin123!) |
| Conduktor Gateway | 6969, 8888 | Kafka proxy for virtual topics (proxy: 6969, admin: 8888) |

Verify services are running:

```bash
docker compose ps
```

All services should show as `healthy`.

## IDE Setup

For editor completion, associate the checkout's
`schemas/stream_project.schema.json` with a single-environment
`stream_project.yml`. The schema expects both `project` and `runtime`.
For split declarations or environment overrides, run
[`streamt validate`](../reference/cli.md#validate) from the project root.

## Troubleshooting

### `command not found: streamt`

Reactivate the virtual environment where you installed the package.

```bash
source .venv/bin/activate
python -m streamt --version
```

### `ModuleNotFoundError: No module named 'confluent_kafka'`

Reinstall from the trusted checkout in the active virtual environment.
The package includes `confluent-kafka` as a base dependency.

```bash
python -m pip install --force-reinstall .
```

### Connection refused to Kafka/Flink

Make sure Docker services are running:

```bash
docker compose ps
docker compose logs kafka
```

---

## Next Steps

Try a [first review](first-review.md), add a [GitOps check to CI](../guides/ci-cd.md)
or follow the [Flink quick start](quickstart.md).
