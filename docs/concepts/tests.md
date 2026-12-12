---
title: Tests
description: Check declarations, sample committed JSON messages and inspect Flink monitoring jobs
---

# Tests

Choose the question you need to answer before interpreting a passing result.

| Command | What a pass means |
|---------|-------------------|
| `streamt test --type schema` | The assertion structure is valid. Where columns are declared, the referenced column names checked by the runner exist. |
| `streamt test --type sample` | The assertions held on the reported number of committed Kafka records. |
| `streamt test --type continuous` | The corresponding Flink monitoring job reported `RUNNING`. Its failure output must be checked separately. |

## Schema tests

The [Kafka Streams starter](../getting-started/kafka-streams.md) includes a
structural test. Renaming the column in this assertion to a name missing
from the declared column list makes it fail.

```yaml
tests:
  - name: eligible_orders_required_id
    model: eligible_orders
    type: schema
    assertions:
      - not_null:
          columns: [id]
```

If the source or model declares no columns, the result explicitly reports a
structure-only check. Schema tests never read records or contact Schema Registry.
They cannot establish non-null values, uniqueness or runtime types. Use
`streamt validate --check-schemas` for registry references and a sample test
for record values.

## Sample tests

For the starter's **original** filter, check the output topic after producing
the sample orders. Only one of the four inputs should have passed.

```yaml
tests:
  - name: eligible_order_values
    model: eligible_orders
    type: sample
    sample_size: 1
    assertions:
      - not_null: {columns: [id, amount]}
      - range: {column: amount, min: 100}
```

Run `streamt -o json test --type sample`. Inspect `data.results[].sample_size`
for the actual count and `warnings` for a short sample. The runner uses a
fresh consumer group, `read_committed` and the earliest retained offset,
without auto-commit. It skips tombstones and expects UTF-8 JSON objects.
The polling budget is ten seconds. A nonempty partial sample can pass with a
warning. An empty sample fails. The default limit is 100 messages.

A sample starts at retained history. If you raise the threshold to 200,
previously emitted records of 150 are still valid historical output. To check
a change, use controlled new inputs with distinct IDs and inspect the resulting
records and offsets. Raising the assertion over all historical data would
incorrectly reject old orders.

### Supported sample assertions

| Assertion | Sample rule |
|-----------|-------------|
| `not_null` | Every listed column must be present and non-null. |
| `accepted_values` | The column must exist and its value must be in the list. Boolean `true` and numeric `1` are distinct. |
| `range` | Each value must be a finite number within the inclusive bounds. Missing values, nulls, strings and booleans fail. Provide `min`, `max` or both. |
| `unique_key` | A scalar field in the JSON value must be present and non-null. Every occurrence after the first counts as a duplicate. |

```yaml
tests:
  - name: order_quality
    model: orders_clean
    type: sample
    sample_size: 1000
    assertions:
      - accepted_values: {column: status, values: [pending, confirmed, shipped]}
      - unique_key: {key: order_id, tolerance: 0.01}
```

For `unique_key`, the duplicate rate is the number of excess occurrences
divided by the sample size. With 100 identical IDs, 99 count as duplicates.
A rate equal to the tolerance passes. The tolerance defaults to zero and must
be between zero and one. The check covers the whole sample.

An empty assertion list, `unique_key.window` or an unsupported sample assertion
such as `accepted_types`, `custom_sql`, `distribution` or `max_lag` fails
before that test consumes messages. The YAML format also accepts declarations
intended for other test types.

## Continuous tests

`streamt test --type continuous` queries Flink for the monitoring job.
A missing job or an unavailable observation cannot establish success.
`streamt test --deploy` currently warns and runs the local checks.
Review generated monitoring SQL and the deployment plan separately.
The command does not inspect violation records, execute alert handlers or
guarantee that every declared assertion was compiled.

## Running tests

```bash
streamt test --type schema
streamt test --type sample --model eligible_orders
streamt -o json test
streamt test --coverage
```

Coverage counts models with a test declaration. The CLI exits with a failure
if a selected test fails. An empty selection returns a zero total, so CI
should also check `data.total` when a specific test must run.

For downstream dependencies, see [exposures](exposures.md).
For control of event emission, see [OpenLineage](../reference/openlineage.md).
