---
title: Documentation
description: Start with one Kafka stream, describe its consumers and review the effects of proposed changes in Git.
---

# streamt documentation

Start with a shared stream. Each team can own its declarations in Git,
including applications deployed by other tools. The same project connects
the Kafka topics, SQL, contracts, tests and deployment settings.

[Try your first review](getting-started/first-review.md){ .md-button .md-button--primary }
[Install streamt](getting-started/installation.md){ .md-button }

## What is streamt?

One team owns payments, another runs a risk service, and a third acts on
its decisions. A change to the payments stream can affect all three teams,
even when only one file changes. streamt connects their topics, schemas,
transformations, connectors, tests and application dependencies in Git.

[Review two commits](guides/ci-cd.md) to see the affected owners and relevant
tests, and optionally reject new contract failures in CI. After approval,
plan and apply supported changes for each environment and check what is running.
An existing topic can stay external. An application can publish and consume
data while its team keeps its own deployment tooling.

```bash
streamt diff --base HEAD~1 --head HEAD --fail-on breaking
```

## What happens if a filter changes?

The [Kafka Streams starter](getting-started/kafka-streams.md) sends eligible
orders to a topic consumed by a declared fraud service.

```sql
SELECT id, amount
FROM {{ ref("raw_orders") }}
WHERE amount >= 100 AND paid = TRUE
```

Raise the minimum to 200 and a new paid order of 150 disappears from the
feed. A paid order of 200 still passes. Both versions produce the same columns.
The [repository experiment](https://github.com/conduktor/streamt/tree/main/experiments/filter-impact)
runs both compiled filters on identical synthetic examples without a broker.

Use the local Docker runner to deploy a reviewed predicate change on Kafka.
It keeps the application ID and committed offsets across a processing pause.
Earlier output stays in the topic. Other runner changes, existing Flink updates
and deployment of custom applications remain unsupported. See the
[support matrix](reference/support-matrix.md) or the
[Flink walkthrough](getting-started/quickstart.md).


---

## Why streamt?

<div class="grid" markdown>

<div class="card" markdown>

### :material-code-braces: Declarative First

Declare inputs and SQL in YAML. Review the topics, jobs and connector configurations generated from your project.

</div>

<div class="card" markdown>

### :material-source-branch: Built-in Lineage

Track dependencies from SQL references and declared application inputs and
outputs. Undeclared application internals remain unknown.

</div>

<div class="card" markdown>

### :material-shield-check: Governance & Quality

Enforce naming conventions, partition requirements, and data classification. Run schema, sample, and continuous tests on your streams.

</div>

<div class="card" markdown>

### :material-terraform: Plan Before Apply

Review resource changes before deployment. See new topics and jobs, supported
connector changes, and blockers for unsafe or unsupported updates.

</div>

</div>

---

## How It Works

```mermaid
graph LR
    A[YAML + SQL] --> B[Parse & Validate]
    B --> C[Compile Artifacts]
    C --> D[Plan Changes]
    D --> E[Apply to Infrastructure]

    E --> F[Kafka Topics]
    E --> I[Kafka Streams Runner]
    E --> G[Flink Jobs]
    E --> H[Connect Connectors]

    style A fill:#e0e7ff,stroke:#5046e5
    style E fill:#d1fae5,stroke:#059669
```

1. **Define** your sources, models, tests, and exposures in YAML
2. **Validate** syntax, references, and governance rules
3. **Compile** to infrastructure-specific artifacts
4. **Plan** to see what will change
5. **Apply** to deploy to Kafka, Flink, and Connect

---

## Quick Example

=== "Define Sources"

    ```yaml title="sources/payments.yml"
    sources:
      - name: payments_raw
        topic: payments.raw.v1
        description: Raw payment events from checkout
        owner: payments-team
        schema:
          registry: confluent
          subject: payments-raw-value
        columns:
          - name: payment_id
            description: Unique payment identifier
          - name: amount
            description: Payment amount in cents
            classification: internal
    ```

=== "Create Models"

    ```yaml title="models/payments_clean.yml"
    models:
      - name: payments_clean
        description: Cleaned and validated payments
        sql: |
          SELECT
            payment_id,
            customer_id,
            amount,
            currency,
            created_at
          FROM {{ source("payments_raw") }}
          WHERE payment_id IS NOT NULL
            AND amount > 0
        topic:
          name: payments.clean.v1
          partitions: 12
          config:
            retention.ms: 604800000
    ```

=== "Add Tests"

    ```yaml title="tests/payments_tests.yml"
    tests:
      - name: payments_schema_test
        model: payments_clean
        type: schema
        assertions:
          - not_null:
              columns: [payment_id, customer_id, amount]
          - accepted_values:
              column: currency
              values: [USD, EUR, GBP]

      - name: payments_sample_test
        model: payments_clean
        type: sample
        sample_size: 1000
        assertions:
          - range:
              column: amount
              min: 0
              max: 1000000
    ```

=== "Run CLI"

    ```bash
    # Validate your project
    streamt validate

    # See what will be deployed
    streamt plan

    # Deploy to infrastructure
    streamt apply

    # Run tests
    streamt test

    # View lineage
    streamt lineage
    ```

---

## Core Concepts

| Concept | Description |
|---------|-------------|
| **Source** | External data entry point (Kafka topic produced by another system) |
| **Model** | Transformation that creates new data streams |
| **Test** | Quality assertion (schema, sample, or continuous) |
| **Exposure** | Documentation of downstream consumers |
| **Materialization** | How a model is deployed (`topic`, `virtual_topic`, `flink`, `sink`) |

[Learn more about concepts →](concepts/overview.md)

---

## Materializations

Materializations are **automatically inferred** from your SQL:

| Type | Auto-detected When | Infrastructure |
|------|-------------------|----------------|
| `topic` | Explicit `executor: kafka_streams` | Local Docker runner and Kafka topic |
| `virtual_topic` | Stateless SQL + Gateway configured | Conduktor Gateway |
| `flink` | Stateful SQL (GROUP BY, JOIN, windows) | Flink SQL job |
| `sink` | `from:` without SQL | Kafka Connect |

Confluent Cloud Flink Statements and its ML functions are not supported
deployment paths. Check the [support matrix](reference/support-matrix.md)
before choosing a runtime.

[Learn more about materializations →](reference/materializations.md)

---

## Installation

Until the first PyPI alpha is published, install the preview from the
repository:

```bash
python -m pip install "git+https://github.com/conduktor/streamt.git@main"
```

Pin an immutable commit SHA for reproducible installs. PostgreSQL deployment
state requires the optional `postgres` extra.

[Full installation guide →](getting-started/installation.md)

---

## Community

- [Slack](https://conduktor.io/slack) — Join the conversation, get help, share ideas
- [GitHub Discussions](https://github.com/conduktor/streamt/discussions) — Ask questions, share ideas
- [GitHub Issues](https://github.com/conduktor/streamt/issues) — Report bugs, request features
- [X/Twitter](https://x.com/getconduktor) — Follow for updates

---

<div style="text-align: center; margin-top: 3rem;">

**Ready to build streaming pipelines the declarative way?**

[Start with Kafka](getting-started/kafka-streams.md){ .md-button .md-button--primary }

</div>
