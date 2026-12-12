---
title: Same Kafka schema, four missing events
description: A Kafka Streams filter passed the same schema checks while dropping four test records. See how offline replay matched committed output across three partitions.
date: '2026-12-12'
template: article.html
category: Testing
slug: kafka-schema-compatibility
---

Take 18 orders and run them through a Kafka Streams filter. Twelve come out.
Change one number in the SQL and send the same 18 orders again. Eight come
out. Every record that reaches the consumer still has the same two fields,
with the same types.

The most useful result of this experiment was the list of four missing
orders. A reviewer could look at each amount and decide whether excluding
that order was intentional. A passing schema check could never supply that
list.

## What schema compatibility answers

[Confluent Schema Registry's compatibility rules](https://docs.confluent.io/platform/current/schema-registry/fundamentals/schema-evolution.html)
describe which versions of a schema can read data written with other
versions. For instance, `BACKWARD` checks whether the new schema can read
data produced with the preceding version. The exact rules depend on the
serialization format.

Now consider a change to this query.

```sql
SELECT id, amount
FROM {{ ref("raw_orders") }}
WHERE amount >= 100 AND paid = TRUE
```

Raise the minimum amount to 200. The output still contains a string
`id` and a nullable `BIGINT` amount. There is no new schema version to
register. A downstream application that expects to check every paid order
worth at least 100 would silently lose some of its inputs.

We tested that scenario with streamt's typed raw JSON runner. We compared
the output schema inferred by the compiler on each side of the change.
The experiment used no registry, Avro serializer or production data.

## Pick records that could disprove the change

A sample of ten expensive paid orders would give both versions a perfect
match. Build a small set around the decision instead. Include values just
below, exactly at and just above each threshold. Change the payment flag
while holding the amount fixed. Include a null amount when the schema allows
it.

The [test harness](https://github.com/conduktor/streamt/blob/main/tests/package/kafka_streams_review_probe.py)
gives every input a stable line number and uses it as the Kafka record key.
Lines 2 through 5 are paid orders worth 100, 101, 150 and 199. All four
qualify under the original rule. A paid order worth exactly 200 qualifies
under both rules. Its unpaid counterpart fails both.

Before changing the running job, the Git review compiled the two revisions
and evaluated the same JSON lines through the Java transformation. The
comparison predicted that lines 2 through 5 would disappear. It also checked
for newly included records and changes to the content of retained records.
Equal counts alone can hide a swap between two orders.

## Check the prediction against Kafka

The [recorded run](https://github.com/conduktor/streamt/blob/main/tests/package/verification/kafka-streams-review.json)
used one local plaintext Kafka broker, three input partitions and three
output partitions. Each batch placed six records on each input partition.
The harness waited for committed input progress, then read each output
partition from the end of the previous batch using
[`read_committed`](https://kafka.apache.org/43/configuration/consumer-configs/).
That setting excludes aborted transactional writes.

| Minimum amount | Committed input offsets | Outputs from 18 new inputs | Change from previous batch |
| --- | --- | --- | --- |
| 100 | 6, 6, 6 | 12 | Baseline |
| 200 | 12, 12, 12 | 8 | Lines 2–5 absent |
| 100 | 18, 18, 18 | 12 | Lines 2–5 present again |

We matched records by key across partitions and checked the projected values
against the expected result independently. The predictions matched in both
directions. Both reviewed job replacements preserved the topic IDs and
committed positions at the time of replacement.

The final row needs a qualification. The harness **sent a fresh batch** after
restoring the original rule. The four newly eligible orders in that batch
appeared. The four excluded in the previous batch stayed excluded. If an
application needs those earlier orders, its owner needs a separate backfill
decision, including how to handle duplicates.

## Try a smaller case in a pull request

From a trusted checkout with streamt installed, use Maven and a JDK 17 or
newer to build the runner. The first build downloads dependencies.

```bash
mvn -q -f runtimes/kafka-streams/pom.xml -DskipTests package
streamt demo --runner-dir runtimes/kafka-streams/target
```

This separate example uses five payments measured in cents. The threshold
changes from 10,000 to 20,000 cents. Look for lines 2 and 3 in the removed
set. Line 4 meets the new threshold. The demo runs locally without a broker.

For a change intended to preserve behavior, the [replay command](../reference/cli.md#diff)
can reject observed differences with `--fail-on output-change`. For a
deliberate rule change, ask the [consumer owner](kafka-consumer-impact.md) to approve the expected
difference. Keep the inputs in Git so the next edit faces the same test.

The three-partition result verifies those inputs on one broker. It gives no
estimate of how often the excluded amounts occur in production. That question
requires a representative distribution from the stream you operate.
