---
template: first-review.html
title: Review your first Kafka change in Git
description: Generate a one-topic streamt project in your browser. Check a proposed field rename against a consumer contract in Git without connecting to Kafka.
---

## Run the offline demo

Use a Mac or Linux machine with Python 3.10–3.14 and Git supporting
`--no-lazy-fetch`. From a trusted checkout of the streamt repository,
install the alpha in a virtual environment. See the [installation guide](installation.md)
for other options.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e .
streamt demo
streamt demo --scenario contract --fail-on breaking
```

The first command after installation reviews a filter edit across Payments,
Risk and Operations. The second deliberately removes a required field.
It should exit with **code 3** and identify `case_router` and `reason_code`.
Neither command touches your Git history. To explore the larger example,
run `streamt demo --write my-flow` with a new destination.

## Replay the sample payments

This optional step reproduces the [recorded example](../assets/reviews/replay.json)
using a trusted local Java build. From the same checkout, use Maven and a
JDK 17 or newer. The first build downloads dependencies.

```bash
mvn -q -f runtimes/kafka-streams/pom.xml -DskipTests package
streamt demo --runner-dir runtimes/kafka-streams/target
```

The filter passes three of five payments before the edit and one after it.
Lines 2 and 3 disappear. This is a local test of the transformation. The
consumer code and the Kafka cluster are outside its scope.

## Test the file you generated

Put the downloaded `stream_project.yml` in a new empty folder outside any
existing checkout. In that folder, start a local test repository. Configure
your Git identity first if needed.

```bash
git init
streamt validate --strict
streamt lineage
git add stream_project.yml
git commit -m "Declare a shared topic and its consumer"
```

Rename the field in the **sources** section only. Leave the consumer's
**exposures** section unchanged. Commit this proposed change locally.

```bash
git add stream_project.yml
git commit -m "Propose a producer field rename"
streamt diff --base HEAD~1 --head HEAD --fail-on breaking
```

Expect code 3 again. Look for your application, its owner and
`missing_column` for the original field. The report compares the files
in those two commits. It cannot see undeclared consumers, inspect application
code or determine what is running in production.

## Bring one change to a real review

Ask the consumer owner which event must keep arriving. Record an anonymized
example in a test and agree on a migration sequence. A common approach is
to publish both fields until the consumer has switched. Check the producer
and consumer versions actually deployed before removing the original field.

Keep the topic external while Terraform or another operator owns it.
The generated file models one dependency with a placeholder broker address.
It is for offline review. Add [CI checks](../guides/ci-cd.md), compare
[declared and observed consumers](../blog/kafka-consumer-impact.md) and
[check event behavior](../blog/kafka-schema-compatibility.md) before
you consider deploying more of the flow with streamt.

If a real review changed your decision or you hit a blocker,
[share an anonymized account on GitHub](https://github.com/conduktor/streamt/issues/new?template=first_review.md).
Issues are public. Keep internal names, payloads, addresses and credentials private.
