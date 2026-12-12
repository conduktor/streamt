# GitOps for streaming teams

Product decision, 12 December 2026. The technical examples below use
synthetic projects. No customer adoption or willingness to pay is established.

The [adoption experiment](2026-12-12-adoption.md) specifies the first user,
the buying decision, organic distribution and the conditions for investing
in the next capability.

## What should a team be able to do?

**Change a shared stream through one pull request, from the first declaration
to a verified deployment.** Developers own the files for their domain.
Platform engineers define shared checks and the deployment process. Other
teams can consume a stream without handing over control of their services.

The unit of value is a change accepted by the teams that depend on it and
delivered to the intended environment. A filter comparison is one example.
The same workflow should handle a contract change, an independently deployed
consumer, a new connector, a transfer of ownership or a deployment failure.
Each still requires its own deployment capabilities and safety checks.

The useful lesson from [dbt's CI workflow](https://docs.getdbt.com/guides/set-up-ci)
is the combination of a versioned project, dependency graph and repeatable
checks on changed nodes and descendants. Streaming adds a constraint.
A deployment can leave clients reading different events indefinitely.
Keep external application boundaries, data contracts, physical topic
identities, committed offsets and recovery evidence in the review process.

## Competing with Confluent

Start with a platform team supporting several application teams on existing
Kafka clusters. Look for changes currently split across application PRs,
infrastructure repositories, dashboards and platform tickets. Ask who can
approve a change and who owns recovery if a consumer stops processing.

| Current option | What it already solves | Where to compete |
| --- | --- | --- |
| [Confluent Cloud for Apache Flink](https://docs.confluent.io/cloud/current/flink/concepts/comparison-with-apache-flink.html) and [dbt](https://docs.confluent.io/cloud/current/flink/operate-and-deploy/best-practices.html) | Managed streaming SQL, deployment workflows and unit tests. Direct Kafka streaming reads and writes target Confluent Cloud. | Keep the existing Kafka topology. Review declared producers, independent services and consumers together without a cloud account. Test on the customer's actual stack before promising portability. |
| [Confluent Platform for Apache Flink](https://docs.confluent.io/cp-flink/current/faq.html) and [Confluent for Kubernetes](https://docs.confluent.io/operator/current/co-manage-flink.html) | Self-managed enterprise deployment, Kubernetes resources and runtime lifecycle. | Offer developers one project across teams and existing deployment tools. Self-hosting alone is a weak reason to switch. |
| [Confluent Stream Lineage](https://docs.confluent.io/cloud/current/stream-governance/stream-lineage.html) | Observed flows, live metrics and producer and consumer activity. | Compare a proposed topology with its predecessor, including former consumers. Use observed traffic to check the completeness of declarations. |
| Existing CI, Terraform, application tests and a service catalog | Often sufficient for one team with known consumers. | Measure whether cross-team review and promotion take less effort after including the cost of maintaining declarations. |

A team standardized on Confluent Cloud with working CI and reliable ownership
may have little reason to switch. The strongest opening is a shared Kafka
estate where teams use different tools and cannot reliably tell who should
review a proposed change. streamt can first coexist with Confluent deployments.
Replacing the broker, operating a managed Flink service and continuous
reconciliation are outside this alpha. No cost advantage has been measured.

## Evidence and limits

- **Five teams, two independent flows.** In the
  [organization example](https://github.com/conduktor/streamt/tree/main/examples/streaming-org)
  a Payments change reaches Risk and Operations through an independently
  deployed service. The report selects two tests and leaves Inventory out.
  Removing a required field in a separate proposal triggers a new contract
  failure. The services themselves are declarations.
- **A blind spot in ordinary fixtures.** Changing an inclusive threshold to
  an exclusive one leaves all four starter fixtures unchanged. The Java
  runner catches the difference on an automatically generated boundary case.
  This is an observation about a single transform. It cannot prove a business
  rule is correct.
- **Prediction versus deployment.** The
  [installed CLI test](https://github.com/conduktor/streamt/blob/main/tests/package/verification/kafka-streams-review.json)
  sends the same 18 labeled inputs on three partitions at thresholds of
  100, 200 and 100. The predicted four removals and four subsequent additions
  match committed Kafka outputs. Both reviewed replacements preserve progress.
  This covers one local plaintext broker and managed topics.
- **Recovery.** A separate [acceptance run](https://github.com/conduktor/streamt/blob/main/tests/package/verification/kafka-streams-public-cli.json)
  covers local and PostgreSQL state on one partition, including a lost Docker
  response after creation. It does not establish high availability, TLS,
  stateful Flink upgrades or arbitrary crash recovery.

## Which investment should come next?

1. **Introduce the project without a migration.** Start with one existing flow.
   Compare declared owners and consumers against the platform team's inventory
   and live observations. Ask each team to confirm its own declarations.
   Track time spent importing, editing and keeping this evidence current.
2. **Follow one contract across repositories.** Export a minimal public
   manifest at a specific producer commit and pin it in a consumer project.
   Check for one authority per managed physical resource. Test stale manifests,
   producer deletion, consumer disagreement and missing ownership. Make
   incomplete coverage visible. Start read-only.
3. **Use the last deployed commit as a comparison point.** Bind approval,
   plan checksum, target environment, observed resources and post-deployment
   checks into one receipt. Test drift, retries and promotion of the same
   commit with separate plans. CI currently records this association externally.
4. **Extend runtime coverage where a pilot gets stuck.** Test an authenticated
   multi-broker cluster, real serialization formats and existing service
   boundaries. Only prioritize a particular runtime when its absence blocks a
   repeated cross-team workflow.

## A two-week pilot

Recruit five platform teams, each supporting two independent consumer teams
and expecting two changes in a fortnight. For each, replay a recent change
with their current process first. Record review time, handoffs, tickets,
missed consumers, deployment evidence and follow-up work.

Then model one shared flow in Git. Ask the downstream teams to verify the
graph independently. On the next change, observe whether the team uses
the workflow unaided. Measure time to a correct decision including setup and
maintenance. Check whether the same commit can be traced through the agreed
environments and whether any downstream owners were missed.

Proposed continuation criteria are three teams contributing real changes, two
independent repeat uses within fourteen days and one budgeted pilot. Require
a useful change in a decision or a 30% reduction in median review time
without additional missed consumers. This is a discovery threshold, not a
market-fit claim.

If teams only want the comparison, test integration with their deployment
tools. If organizations cannot share a repository, prioritize the contract
manifest. If declaration maintenance outweighs the value, test automated
import and ownership verification before expanding runtime scope. If nobody
repeats, revisit the problem with the platform lead.

Keep local authoring, comparison and tests open. Test whether organizations
will pay for coordinated policy enforcement, cross-project inventory and
auditable promotion. Ask a budget owner to fund a scoped pilot before
building a hosted control plane.
