---
title: Who consumes this Kafka topic?
description: Trace a Kafka change from consumer groups to the services, output topics and teams downstream. Learn where broker observations stop and declared lineage helps.
date: '2026-12-12'
template: article.html
category: Lineage
slug: kafka-consumer-impact
---

A developer wants to change which payments reach
`payments.review-candidates.v1`. The risk service reads that topic. A case
routing service reads a different topic, `risk.decisions.v1`. Should the team
running the case router review the change?

Yes, if the risk service publishes decisions based on those payments.
The case router can receive fewer cases without ever subscribing to the topic being
changed. Even a perfect list of direct subscribers would leave it out.

To answer “who consumes this Kafka topic?” for a release, do two passes.
First identify what the broker can tell you about direct readers. Then walk
through each reader that also writes to another stream.

## Start with a group you can explain

In the [streaming organization example](https://github.com/conduktor/streamt/tree/main/examples/streaming-org),
the service declares the consumer group `risk-engine-v1`. On a cluster where
that group exists and you have permission to inspect it, the Apache Kafka
distribution includes a tool for checking its state. Set `BOOTSTRAP` to
your broker address and use your cluster's client configuration.

```bash
bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --describe --group risk-engine-v1

bin/kafka-consumer-groups.sh --bootstrap-server "$BOOTSTRAP" \
  --describe --group risk-engine-v1 --members --verbose
```

The first view shows partition offsets and lag. The second shows active
members and their assignments. If you only know the topic name, start with
the groups visible to your account using `--list`, then inspect candidate
groups for that topic. The [Kafka operations guide](https://kafka.apache.org/43/operations/basic-kafka-operations/)
covers these views and the permissions they require.

Record the cluster, group ID, topic, partitions and observation time. A group
name copied from staging can look convincing in a production review.

Two details matter when interpreting the result.

- A scheduled consumer can be idle when you inspect it. Kafka also supports
  [manual partition assignment](https://kafka.apache.org/43/javadoc/org/apache/kafka/clients/consumer/KafkaConsumer.html),
  where a client can commit offsets while operating outside group coordination.
- A lag of zero tells you that committed progress has caught up to the
  reported end offset. A [filter change](kafka-schema-compatibility.md) can prevent a payment from reaching the
  topic in the first place. The consumer has no offset to fall behind on
  for that payment.

## Follow the service that writes another topic

Ask the service owner what it publishes after reading a candidate. In the
example, Risk records the answer in a small file alongside the rest of the
streaming project.

```yaml
exposures:
  - name: risk_engine
    type: application
    role: both
    owner: risk-team
    consumer_group: risk-engine-v1
    consumes: [{ref: review_candidates}]
    columns:
      - {name: payment_id, type: STRING}
      - {name: amount_cents, type: BIGINT}
    produces: [{source: risk_decisions}]
```

The key line is `produces`. It connects the deployed service to its output.
The word `source` here means that the topic is external to streamt's resource
management. Risk still owns it. Operations separately declares that
`case_router` consumes `risk_decisions` and needs a `reason_code` to choose
a queue.

From a trusted checkout with streamt installed, follow the path from the
logical model that writes the candidate topic.

```bash
streamt lineage -p examples/streaming-org \
  --model review_candidates --downstream
```

The result follows four nodes.

```text
review_candidates → risk_engine → risk_decisions → case_router
```

The graph makes a claim that a service owner can verify. It says nothing
about whether the service is running today or whether each candidate
generates one decision. Risk may batch, suppress or combine events. Ask its
owner which cases actually reach Operations.

## Turn discrepancies into a review list

Keep the observed groups and [declared applications](../concepts/exposures.md)
side by side. An unmatched row deserves a specific follow-up.

| What you find | What to do before deciding |
| --- | --- |
| Active reader without a declaration | Identify the deployment behind the client ID and confirm its owner. |
| Declared reader with no active members | Check its schedule, cluster and most recent successful run. |
| Service that publishes another topic | Follow the output and ask its consumers which decisions they depend on. |

After [installing the prerelease](../getting-started/installation.md), run
`streamt demo`. The threshold change reaches Payments, Risk and Operations.
The unrelated inventory flow stays out. Then run
`streamt demo --scenario contract`. Removing `reason_code` from Risk's output
gives a more precise finding. Operations explicitly requires a field that
would disappear.

The [Git review](../guides/ci-cd.md) follows declarations within one project.
It never queries the broker. If the path ends at a service in another
repository, have its owner confirm the next hop and record it. That small
addition gives the next reviewer a place to start.
