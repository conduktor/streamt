---
title: Kafka GitOps when Terraform already owns the topics
description: Introduce Kafka GitOps one shared flow at a time. Keep existing Terraform ownership, review SQL and consumer contracts in Git, and plan each deployment separately.
date: '2026-12-12'
template: article.html
category: GitOps
slug: kafka-gitops
---

Suppose Checkout wants to increase retention on its payments topic, while
Payments wants to raise the threshold for sending a transaction to Risk.
Both changes affect the same stream. They need different reviewers, different
permissions and different deployment tools.

Start your Kafka GitOps rollout by deciding **who can change each resource**.
If Terraform already manages the topic, keep the retention change there.
Give Payments a way to review its SQL alongside the contracts of the services
that depend on it. You can try that workflow before giving another tool write
access to the cluster.

## Make the first pull request boring

Choose [one existing topic](../getting-started/first-review.md) with a planned
change and a known downstream team. In the first
pull request, record how it works today. Ask the producer to confirm the
physical topic and serialization format. Ask the consumer to identify the
fields it relies on and the owner of its deployment.

Here is the input from the [five-team example](https://github.com/conduktor/streamt/tree/main/examples/streaming-org).

```yaml
sources:
  - name: payment_events
    owner: checkout-team
    ownership: {mode: external}
    topic: checkout.payments.us.v1
    columns:
      - {name: payment_id, type: STRING, required: true}
      - {name: amount_cents, type: BIGINT, required: true}
      - {name: paid, type: BOOLEAN, required: true}
```

The two ownership fields answer different questions. The `owner` tells a
developer whom to ask about the meaning of `paid`. The `external` lifecycle
mode leaves the topic under its existing manager. Both streamt and Terraform
can refer to the same topic while only Terraform changes its retention.

For an existing project with authorized Kafka access,
[`streamt import --dry-run`](../reference/cli.md#import) can preview matching
topics before you write declarations. Narrow the selection with `--include`.
Discovery can supply names and, in some setups, schema metadata. Someone
still needs to explain whether `paid` means authorization or settlement.

## Give each resource one manager

Terraform tracks the association between configuration and deployed objects
in [its state](https://developer.hashicorp.com/terraform/language/state/purpose).
A second deployment tool can hold a different view of the same object.
If both can write the topic configuration, a later apply can undo an earlier
decision.

Write down the division of responsibility before adding a managed output.
For the example, the teams could agree on this split.

| Resource | Who changes it | Where to review the change |
| --- | --- | --- |
| Existing checkout topic | Platform team through Terraform | Infrastructure repository |
| Screening SQL and its new output topic | Payments through streamt | Streaming project |
| Risk service and its output topic | Risk through its current delivery tools | Service and infrastructure repositories |
| Fields required by Operations | Operations | Application declaration in the streaming project |

If the proposed output topic already exists, stop and identify its current
manager. A matching name alone gives no reason to transfer control.

From a trusted checkout with streamt installed, inspect the proposed scope.

```bash
streamt validate --strict -p examples/streaming-org
streamt test --type schema -p examples/streaming-org
streamt plan --offline -p examples/streaming-org
```

The offline plan assumes a fresh deployment. It lists one Kafka Streams job
and its output topic, `payments.review-candidates.v1`. The three existing
topics remain external. This is a useful check on what the project intends
to create. It cannot tell you whether that output name is already taken.

## Put the decision in the right job

For the second pull request, change the screening rule. Use
[GitHub CODEOWNERS](https://docs.github.com/en/repositories/managing-your-repositorys-settings-and-features/customizing-your-repository/about-code-owners)
to request review from owners of edited files. A change to
`models/payments.yml` can leave every Risk and Operations file untouched.
The [downstream dependencies](kafka-consumer-impact.md) give the author a
reason to invite both teams.

In a read-only review job, use a trusted streamt installation and the two
commit IDs from the pull request. Both commits must be available locally.

```bash
python -I -m streamt diff -p examples/streaming-org \
  --base "$BASE_SHA" --head "$HEAD_SHA" --fail-on breaking
```

Start by blocking newly broken declarations. Ask reviewers to record one
example of a payment whose treatment should change. A
[schema-compatible filter edit](kafka-schema-compatibility.md) can pass the
automated check while still needing a business decision.

## Promote the approved commit

After merge, run the project checks in a trusted job. Generate an online
plan for the target environment, inspect its actions and blockers, and apply
the reviewed plan using that environment's credentials. Record the commit,
plan checksum and observed result together. Repeat planning for production.
The [CI guide](../guides/ci-cd.md) walks through the handoff.

[OpenGitOps](https://opengitops.dev/) includes automatic pulling and continuous
reconciliation in its principles. Today's streamt workflow runs when CI or an
operator invokes it. Schedule drift checks separately and assign someone to
handle discrepancies.

Before expanding beyond one connected project, ask the next team to trace a
real change from the pull request to a running resource. If they can identify
the deployment owner, the downstream reviewer and the evidence of what shipped,
you have a pattern worth repeating.
