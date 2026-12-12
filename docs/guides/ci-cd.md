---
title: GitOps for streaming teams
description: Review changes to shared Kafka streams in Git, promote an approved commit and check the deployed resources.
---

# GitOps for streaming teams

Payments raises the review threshold from USD 100 to USD 200. Only the SQL
filter in `models/payments.yml` changes. Risk may receive fewer payments,
and Operations may see fewer cases. Should both teams review the change?

With [this prerelease installed](../getting-started/installation.md), try the
same policy against two proposals in disposable Git repositories.

```bash
streamt demo --fail-on breaking
streamt demo --scenario contract --fail-on breaking
```

The threshold change passes and names Payments, Risk and Operations.
Inventory stays out. The second command intentionally exits 3 because Risk
removes `reason_code`, a field Operations requires.

## Start with one shared stream

[Declare one existing topic](../getting-started/first-review.md) and ask its
producer and consumer to confirm the fields and owners. A topic
[managed through Terraform](../blog/kafka-gitops.md) can stay external.
Record both inputs and outputs of independent services so the review can
[follow the next consumer](../blog/kafka-consumer-impact.md). Use `CODEOWNERS`
for edited files and the downstream report for owners whose files never changed.

| Decision | Evidence | Who acts |
| --- | --- | --- |
| Can we merge this change? | Git comparison, test coverage and consumer review | Producer and affected teams |
| Can we deploy this commit here? | Online plan against one environment | Platform team or delegated approver |
| Did the deployment work? | Health, live checks and expected output | Service owner |

Each comparison covers one project. Run a separate check per project in a
monorepo. Record external applications and contracts explicitly at project
boundaries. streamt cannot discover dependencies across repositories or
enforce approvals in your Git host.

## Review pull requests without deployment credentials

Use a read-only job on a disposable runner. Replace `<trusted-commit-sha>`
with a reviewed, full streamt commit containing the Git review feature.
Keep the workflow under platform review and pin actions to trusted revisions.
Use [checkout](https://github.com/actions/checkout) with both Git objects
available locally. The comparison never fetches missing history.

```yaml
# streamt:skip — GitHub Actions workflow
name: Review streaming changes
on: pull_request
permissions:
  contents: read
jobs:
  review:
    runs-on: ubuntu-latest
    strategy:
      fail-fast: false
      matrix:
        target: [staging, prod]
    steps:
      - uses: actions/checkout@v6
        with:
          fetch-depth: 0
          persist-credentials: false
      - uses: conduktor/streamt@<trusted-commit-sha>
        with:
          mode: review
          project-directory: .
          environment: ${{ matrix.target }}
          base: ${{ github.event.pull_request.base.sha }}
          head: ${{ github.event.pull_request.head.sha }}
          fail-on: breaking,unowned,untested
```

This example assumes a project at the repository root with
[staging and prod environments](multi-environment.md). For a single
environment, remove `strategy` and the `environment` input. The action
compares the exact commits in the event, ignoring the checked-out merge
result and local edits. It writes Markdown to the job summary, including
on policy rejection. It posts no comments and produces no deployment plan.

!!! warning "Keep untrusted changes out of privileged jobs"

    Use `pull_request` with no deployment secrets or access to your deployment
    hosts. Never install streamt from the proposed checkout or use `uses: ./`
    there. Keep validation, compilation, project tests, planning and deployment
    in trusted jobs. Even offline planning can load environment files and
    render project templates. See [GitHub's pull request guidance](https://docs.github.com/en/actions/reference/security/securely-using-pull_request_target).

### Choose what blocks a merge

Omit `fail-on` to start with reporting only. Enable checks as teams agree on
the ownership and testing expectations for shared streams.

| Policy | What causes a rejection |
| --- | --- |
| `breaking` | A new declared breakage, such as removing a column required by an application |
| `unowned` | An affected application lacks a declared owner in the proposed revision, or in the base if removed |
| `untested` | An affected SQL or macro model in the proposed revision has no test with assertions |

Inspect and run selected tests before relying on them. A
[filter change can pass all three policies](../blog/kafka-schema-compatibility.md)
while changing which events reach a service. Ask owners about missing
consumers and boundary cases.

For GitLab CI or another runner, install a trusted build in an isolated
environment and pass the two local commit IDs as arguments. Repeat the CLI
flag for each policy. Set `BASE_SHA` and `HEAD_SHA` from the merge request
metadata.

```bash
python -I -m streamt -o json diff -p . --env staging \
  --base "$BASE_SHA" --head "$HEAD_SHA" \
  --fail-on breaking --fail-on unowned --fail-on untested
```

Exit 0 means the comparison succeeded under the selected policies. Exit 3
includes a complete report and rejects the change. Treat any other failure
as an incomplete review. For a supported Kafka Streams filter, use
[local replay](../reference/cli.md#diff) with a trusted runner build and
synthetic events to check a specific example. The composite review action
does no Java execution.

## Plan from the approved commit

After merge, check out the approved commit in a clean, trusted job. Use the
same pinned streamt build throughout promotion. Inject the selected
environment's credentials from the CI secret store. Keep credentials and
`.env` files out of Git.

The default composite action mode, `plan`, runs strict validation and saves a
plan with `plan-path` and `plan-checksum` outputs. Its default `offline: true`
assumes a fresh deployment and cannot authorize an apply. For online planning
set `offline: false` or use the CLI below. A successful plan command can still
report a deployment blocker.

The following Bash steps assume a project with schema tests, `jq`, `sha256sum`, a full
`APPROVED_COMMIT` from trusted CI metadata and a fresh private `ARTIFACT_DIR`
outside the checkout. Start with `TARGET=staging` in the deployment job.

```bash
set -euo pipefail
test "$(git rev-parse HEAD)" = "$APPROVED_COMMIT"
streamt validate --env "$TARGET" --strict
streamt -o json test --env "$TARGET" --type schema > "$ARTIFACT_DIR/tests.json"
jq -e '.status == "ok" and .data.total > 0' "$ARTIFACT_DIR/tests.json"
streamt -o json plan --env "$TARGET" --out "$ARTIFACT_DIR/plan.json" \
  > "$ARTIFACT_DIR/review.json"
jq -e '.status == "ok" and .data.offline == false and
       .data.is_apply_blocked == false and .data.plan_checksum != null' \
  "$ARTIFACT_DIR/review.json"
sha256sum "$ARTIFACT_DIR/plan.json"
```

Review the changes, risks, ownership requirements and checksum in
`review.json`. Store the exact `plan.json` as a restricted immutable artifact
bound to the commit, target and CI run. Record its SHA-256 digest as
`APPROVED_PLAN_SHA256` in the approval system. This file digest is separate
from streamt's internal plan checksum. The CI system must establish who
produced and approved the artifact.

## Apply and promote

In the approved job, restore the reviewed artifact from that run, check out
the same commit and use the same target, runtime and deployment state. Keep
the approved values in protected CI metadata. Serialize deployments to a
given project and environment.

```bash
set -euo pipefail
test "$(git rev-parse HEAD)" = "$APPROVED_COMMIT"
test "$(sha256sum "$ARTIFACT_DIR/plan.json" | cut -d' ' -f1)" = "$APPROVED_PLAN_SHA256"
streamt apply --env "$TARGET" --plan "$ARTIFACT_DIR/plan.json" --confirm-env "$TARGET"
streamt status --env "$TARGET" --health
```

Protected environments require a saved plan and confirmation. Set
`safety.require_reviewed_plan: true` to require a plan in other shared
environments too. If the plan is stale, stop and review a new online plan.
If a write may have succeeded, follow the [recovery runbook](state-recovery.md)
before attempting another deployment.

Verify representative downstream output in staging. Then promote **the same
commit** with `TARGET=prod`. Repeat planning, approval, apply and checks with
production credentials and a fresh artifact directory. A staging plan is
bound to staging.

## Check for drift

Schedule checks against the last deployed commit for each environment.
Use `status --health` to fail on missing, unhealthy or drifted resources
within its observation scope. Add `--include-external` to inspect external
declarations explicitly. Application declarations do not probe the application.

```bash
streamt -o json status --env "$TARGET" --health --include-external
streamt -o json diff --env "$TARGET"
```

Without Git refs, `diff` queries Kafka for model topics and sources. Inspect
the report for drift and skipped checks. The exit code alone cannot certify
a match. Investigate discrepancies before proposing a corrective change.
streamt has no automatic reconciliation loop.

## Deployment state and runtime limits

Local state requires a persistent host and provides no cross-host locking.
For shared jobs, install the PostgreSQL extra at the trusted revision and
follow the [PostgreSQL deployment-state guide](postgres-deployment-state.md)
to initialize and migrate each store before use.

```bash
python -m pip install "streamt[postgres] @ git+https://github.com/conduktor/streamt.git@<trusted-commit-sha>"
```

Use the configured v2 writer DSN alone for ordinary plan, apply and recovery
jobs. Keep the administrative credential separate. Only a direct connection
to one standalone primary is supported. Configure backups, test restores
and rehearse recovery before enabling deployments.

PostgreSQL shares deployment state. The Kafka Streams runner still requires
the same local Docker daemon and image for its lifecycle. It supports a
reviewed filter-only replacement as the sole change. Existing Flink updates
remain blocked. Check the [support matrix](../reference/support-matrix.md)
before enabling a deployment job for a new resource type.
