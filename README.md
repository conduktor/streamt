<div align="center">

# streamt

GitOps for data streaming

[![Python 3.10–3.14](https://img.shields.io/badge/python-3.10--3.14-blue.svg)](https://www.python.org/downloads/)
[![License](https://img.shields.io/badge/license-Apache%202.0-green.svg)](https://github.com/conduktor/streamt/blob/main/LICENSE)
[![CI](https://github.com/conduktor/streamt/actions/workflows/ci.yml/badge.svg)](https://github.com/conduktor/streamt/actions)
[![Status](https://img.shields.io/badge/status-alpha-orange.svg)]()

[Website](https://conduktor.github.io/streamt/) • [First review](https://conduktor.github.io/streamt/getting-started/first-review/) • [Getting Started](#quick-start) • [Examples](https://github.com/conduktor/streamt/tree/main/examples) • [Local Development](https://github.com/conduktor/streamt/blob/main/LOCAL_DEVELOPMENT.md) • [Community](https://conduktor.io/slack)

</div>

---

## What is streamt?

streamt gives teams a shared way to develop, test and deploy changes to
streaming systems. Put topics, schemas, SQL, connectors, application contracts,
owners and tests in Git. Each team can change its own files and see which
other teams depend on them. Keep an existing Kafka deployment and bring
resources under management incrementally.

### Try a change across five teams

Payments edits one SQL filter. Risk reads the resulting stream and publishes
decisions to another topic. Operations consumes those decisions. Who should
review the pull request? Which tests cover the change?

From the root of a trusted checkout of this prerelease, use a Python 3.10–3.14
virtual environment on macOS or Linux and Git with `--no-lazy-fetch` support.

```bash
python -m pip install -e .
streamt demo
streamt demo --scenario contract
```

Each demo compares two commits in a temporary Git repository. The filter
change identifies Payments, Risk and Operations and selects two schema tests.
The contract change removes `reason_code`, a field Operations needs. Add
`--fail-on breaking` to reject it with exit code 3. Both reviews work offline
without a broker, Docker, Java or cloud credentials.

Run `streamt demo --write payments-review` to save the original
[five-team project](examples/streaming-org/README.md) in a new directory.
Or [generate a project for one topic you already operate](https://conduktor.github.io/streamt/getting-started/first-review/).

### From a pull request to a deployment

| Stage | What teams do |
| --- | --- |
| Map existing streams | Import topics as external sources. Declare who consumes and produces each stream, including independently deployed services. |
| Review | Compare two commits. Inspect impact paths, proposed reviewers, relevant tests and new contract failures. |
| Test | On a trusted revision, run validation and tests. Optionally compare two supported SQL transforms on identical JSON events. |
| Promote | Generate a fresh online plan for the approved commit in each environment. Review and apply the plan, then check health and drift. |

```bash
# From a streamt project with both commits available locally
streamt diff --base HEAD~1 --head HEAD --fail-on breaking
streamt -o json diff --base HEAD~1 --head HEAD --fail-on unowned --fail-on untested
```

The [GitOps guide](docs/guides/ci-cd.md) includes a GitHub Actions workflow.
If Terraform already manages your topics, [divide ownership explicitly](docs/blog/kafka-gitops.md).
The CLI also works in other CI systems. Git review covers one project's
declarations. It cannot discover undeclared consumers or approve a deployment.
Existing tools can continue running custom applications and operating brokers.
streamt has no always-on reconciliation controller.

### Test a Kafka Streams filter locally

To replay the Payments change, use the same checkout and installation with
Maven and a JDK 17+. The initial build downloads dependencies.

```bash
mvn -q -f runtimes/kafka-streams/pom.xml -DskipTests package
streamt demo --runner-dir runtimes/kafka-streams/target
```

The Java runner evaluates both filters on [five synthetic payments](examples/streaming-org/payments.jsonl).
Raising the minimum from USD 100 to USD 200 excludes lines 2 and 3 while the
output schema stays the same. [Git replay](docs/reference/cli.md#diff) also
generates boundary cases. See [how the predictions compared with Kafka](docs/blog/kafka-schema-compatibility.md)
or [try the separate seven-order experiment](experiments/filter-impact/README.md).

### Run on Kafka

Follow the [Kafka Streams walkthrough](docs/getting-started/kafka-streams.md)
to create the topics and runner, verify actual output and change the filter.
The local Docker runner needs no Flink. It accepts one typed JSON input, a
projection and simple filters. An online reviewed update can change the
predicate and resume at committed offsets after a processing pause. Already
emitted records remain in the output.

**Alpha scope.** Existing Flink updates and changes to the Kafka Streams
projection, schema or runtime identity are blocked. Use
`status --include-external` for live checks on external declarations. See the
[support matrix](docs/reference/support-matrix.md) for backend limits.

## Features

| Feature | Description |
|---------|-------------|
| **Git review** | Compare committed declarations, route changes to owners and select related tests |
| **Lineage** | Automatic dependency tracking from SQL |
| **Policy-as-code** | Classification, masking, retention, and owner rules enforced at compile time |
| **Testing** | Schema, sample, and continuous tests |
| **Plan/Apply** | Review supported resource changes and blockers before deployment |
| **Agent-Friendly** | Structured JSON output for LLM/CI integration |
| **Documentation** | Auto-generated docs with lineage diagrams |

## How It Works

streamt compiles your YAML definitions into deployable artifacts:

1. **Sources** → Metadata only (external topics you consume)
2. **Models with SQL** → Processing jobs that read from sources/models and write to output topics
3. **Sinks** → Kafka Connect connector configurations

For the Flink path, streamt generates `CREATE TABLE` statements, the
transformation query, and `INSERT INTO` for the output topic. A configured
Gateway can handle a limited virtual-topic path described below. Explicit Kafka
Streams models compile to a versioned plan consumed by the fixed runner; they
do not require Flink. They support only one typed raw-JSON input, direct column
projection, AND-only filters, and one output. Joins, aggregation, windows, and
arbitrary application images are outside this backend.

## Materializations

Materializations are **automatically inferred** from your SQL:

| SQL Pattern | Inferred Type | Creates |
|-------------|---------------|---------|
| Stateless (`WHERE`, projections) | `virtual_topic` | Gateway rule (if available) |
| Stateless (no Gateway) | `flink` | Flink job (fallback) |
| Stateful (`GROUP BY`, `JOIN`, windows) | `flink` | Flink job + Kafka topic |
| `from:` only (no SQL) | `sink` | Kafka Connect connector |
| Explicit `materialized: virtual_topic` | `virtual_topic` | Conduktor Gateway rule* |
| Explicit `executor: kafka_streams` | `topic` | Kafka topic + fixed local Docker runner |

> *`virtual_topic` requires [Conduktor Gateway](https://www.conduktor.io/gateway/).
> Confluent Cloud Flink Statements and its ML functions are not supported
> deployment paths. The support matrix defines the exact Gateway boundary.

### Simple Surface, Full Control

Most models only need `name` and `sql`. Infrastructure fields like `topic:` and `flink:` are optional top-level overrides:

```yaml
# Simple: just the essentials
- name: valid_orders
  sql: SELECT * FROM {{ source("orders") }} WHERE status = 'valid'

# Full control: tune performance when needed
- name: hourly_stats
  sql: |
    SELECT window_start, window_end, COUNT(*)
    FROM TABLE(TUMBLE(TABLE {{ ref("valid_orders") }}, DESCRIPTOR(ts), INTERVAL '1' HOUR))
    GROUP BY window_start, window_end

  flink:
    parallelism: 4
    checkpoint_interval_ms: 60000
  topic:
    partitions: 12
```

## Quick Start

### Installation

For this alpha, install from a trusted source checkout as shown above.
To install directly from Git, replace `<trusted-commit-sha>` with the full
published revision containing the commands you need.

```bash
python -m pip install "git+https://github.com/conduktor/streamt.git@<trusted-commit-sha>"
```

See [installation](docs/getting-started/installation.md) for environment setup
and optional dependencies.

### Create a Project with Flink

```bash
# Scaffold an empty project
streamt init

# Or discover from existing Kafka infrastructure
streamt init --discover --kafka localhost:9092 --schema-registry http://localhost:8081

# Discover from Confluent Cloud
streamt init --discover \
  --kafka $CC_BOOTSTRAP \
  --security-protocol SASL_SSL \
  --sasl-mechanism PLAIN \
  --sasl-username $CC_API_KEY \
  --sasl-password $CC_API_SECRET \
  --schema-registry $CC_SR_URL \
  --sr-username $CC_SR_KEY \
  --sr-password $CC_SR_SECRET
```

```yaml
# stream_project.yml
apiVersion: streamt.dev/v1alpha1

project:
  name: my-pipeline
  version: "1.0.0"

runtime:
  kafka:
    bootstrap_servers: localhost:9092
    # For Confluent Cloud, add:
    # security_protocol: SASL_SSL
    # sasl_mechanism: PLAIN
    # sasl_username: ${CC_API_KEY}
    # sasl_password: ${CC_API_SECRET}
  flink:
    default: local
    clusters:
      local:
        rest_url: http://localhost:8082
        sql_gateway_url: http://localhost:8084

defaults:
  topic:
    partitions: 6
    replication_factor: 3

sources:
  - name: events
    topic: events.raw.v1

models:
  - name: events_clean
    sql: |
      SELECT event_id, user_id, event_type
      FROM {{ source("events") }}
      WHERE event_id IS NOT NULL
```

### CLI Commands

```bash
# Validate configuration
streamt validate

# See what will change
streamt plan

# Deploy to infrastructure
streamt apply

# Run tests
streamt test

# View lineage
streamt lineage

# Inspect resources
streamt list models
streamt show model order_metrics

# Structured JSON output (for agents/CI)
streamt -o json validate
streamt -o json list sources
streamt -o json show model order_metrics
```

## Multi-Environment Support

streamt supports managing multiple environments (dev, staging, prod) with different configurations.

### Setup

Create an `environments/` directory with YAML files for each environment:

```
my-project/
├── stream_project.yml      # No runtime section needed
├── environments/
│   ├── dev.yml
│   ├── staging.yml
│   └── prod.yml
└── models/
```

Each environment file defines its runtime configuration:

```yaml
# environments/prod.yml
environment:
  name: prod
  description: Production environment
  protected: true  # Requires a reviewed plan and confirmation for apply

runtime:
  kafka:
    bootstrap_servers: ${PROD_KAFKA_SERVERS}
  schema_registry:
    url: ${PROD_SR_URL}
  flink:
    default: prod-cluster
    clusters:
      prod-cluster:
        rest_url: ${PROD_FLINK_URL}

safety:
  confirm_apply: true
  allow_destructive: false  # Block destructive operations
  require_reviewed_plan: true  # Also available for unprotected shared envs
```

### CLI Usage

```bash
# Target a specific environment
streamt validate --env dev
streamt plan --env prod --out prod.plan.json
streamt apply --env staging

# Use STREAMT_ENV environment variable
export STREAMT_ENV=prod
streamt validate

# Protected environment apply after reviewing prod.plan.json
streamt apply --env prod --plan prod.plan.json --confirm-env prod

# Override destructive safety
streamt apply --env prod --plan prod.plan.json --confirm-env prod --force

# Validate all environments at once
streamt validate --all-envs

# List available environments
streamt envs list

# Show resolved config (secrets masked)
streamt envs show prod
```

### .env File Loading

Environment variables are loaded with precedence:

1. `.env` (base, always loaded)
2. `.env.{environment}` (if exists, e.g., `.env.prod`)
3. Actual environment variables (highest priority)

## Examples

### Source with Schema Registry

```yaml
sources:
  - name: orders_raw
    topic: orders.raw.v1
    ownership:
      mode: external              # Sources are observe-only by default
    schema:
      registry: confluent          # Pull schema from Schema Registry
      subject: orders-raw-value    # SR subject name
      version: latest              # Or a positive, pinned version number
      format: avro                 # Must match the registered schema type
    columns:
      - name: order_id
        description: Unique order identifier
      - name: customer_id
        classification: internal
```

Inline schemas are also supported when Schema Registry isn't available:

```yaml
sources:
  - name: orders_raw
    topic: orders.raw.v1
    ownership:
      mode: managed               # Explicitly lifecycle-manage this schema artifact
    schema:
      format: avro
      definition: |
        {
          "type": "record",
          "name": "Order",
          "fields": [
            {"name": "order_id", "type": "string"},
            {"name": "amount", "type": "double"},
            {"name": "customer_id", "type": "string"}
          ]
        }
```

Run `streamt validate --check-schemas` to verify external subjects, selected
versions, declared formats, and version-pinned reference graphs using read-only
Schema Registry requests. Avro and JSON Schema documents are decoded as JSON;
Protobuf content remains raw text, so this check does not infer columns from
Protobuf or validate message semantics.

### Simple Transform (Gateway or Flink)

```yaml
- name: high_value_orders
  sql: |
    SELECT * FROM {{ source("orders_raw") }}
    WHERE amount > 10000
```

### Windowed Aggregation (Auto-Inferred as Flink)

```yaml
- name: hourly_revenue
  sql: |
    SELECT
      window_start,
      window_end,
      SUM(amount) as revenue
    FROM TABLE(TUMBLE(TABLE {{ ref("orders_clean") }}, DESCRIPTOR(ts), INTERVAL '1' HOUR))
    GROUP BY window_start, window_end
```

Window TVF syntax (`TABLE(TUMBLE(...))`) is the recommended Flink SQL pattern. Legacy `GROUP BY TUMBLE(ts, ...)` is also supported.

### Export to Warehouse (Auto-Inferred as Sink)

```yaml
- name: orders_snowflake
  from: orders_clean  # No SQL = sink
  connector:
    type: snowflake-sink
    config:
      snowflake.database.name: ANALYTICS
```

### Data Quality Tests

```yaml
tests:
  - name: orders_quality
    model: orders_clean
    type: sample
    assertions:
      - not_null: { columns: [order_id, amount] }
      - range: { column: amount, min: 0, max: 1000000 }
```

## Architecture

```
┌─────────────┐     ┌─────────────┐     ┌─────────────┐
│    YAML     │────▶│   Compile   │────▶│  Artifacts  │
│  + SQL      │     │  & Validate │     │   (JSON)    │
└─────────────┘     └─────────────┘     └──────┬──────┘
                                               │
                    ┌──────────────────────────┼──────────────────────────┐
                    ▼                          ▼                          ▼
             ┌─────────────┐           ┌─────────────┐           ┌─────────────┐
             │    Kafka    │           │    Flink    │           │   Connect   │
             │   Topics    │           │    Jobs     │           │ Connectors  │
             └─────────────┘           └─────────────┘           └─────────────┘
```

## License

Apache 2.0

---

<div align="center">

**[Documentation](https://conduktor.github.io/streamt/)** • **[Examples](https://github.com/conduktor/streamt/tree/main/examples)** • **[Local Development](https://github.com/conduktor/streamt/blob/main/LOCAL_DEVELOPMENT.md)** • **[Community](https://conduktor.io/slack)**

</div>
