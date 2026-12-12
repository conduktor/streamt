# Who needs to review a change to payment screening?

Five teams share one streamt project. Payments wants to raise the minimum
transaction sent for risk checks from USD 100 to USD 200. The fields stay
the same. Operations may see fewer cases even though its service reads a
different topic.

```text
checkout-team     payment_events       external topic
                        ↓
payments-team     review_candidates    managed Kafka Streams SQL and output topic
                        ↓
risk-team         risk_engine          custom application
                        ↓
risk-team         risk_decisions       external topic
                        ↓
operations-team   case_router          custom application

inventory-team    inventory_updates → stock_notifier   separate flow
```

Each team edits its own files under `sources/`, `models/`, `tests/` and
`exposures/`. The risk team declares both sides of its application in
[its exposure file](exposures/risk.yml). That link keeps Operations visible
across a service deployed outside streamt. The application code never runs here.

## Run the reviews

From the repository root, use a Python environment with this checkout
installed (`python -m pip install -e .`) and Git with `--no-lazy-fetch` support.

```bash
python examples/streaming-org/demo.py
```

The script runs the installed CLI against two disposable Git repositories,
each containing a baseline commit and one proposal. It never edits your checkout.
Each review runs `streamt diff --base HEAD~1 --head HEAD --fail-on breaking`.

1. **Payments raises the threshold.** Ask Payments, Risk and Operations to
   review. Inventory stays out. The declared contracts still match, so the CLI
   exits 0. The report lists the two relevant schema tests for the reviewer.
2. **Risk removes `reason_code`.** The contract of `case_router` still requires
   this field. The CLI exits 3. The demo succeeds when it sees this rejection.

To observe the SQL change on the [five synthetic payments](payments.jsonl),
use a trusted local build of the Java runner. Building requires Maven, JDK 17+
and an initial dependency download.

```bash
mvn -q -f runtimes/kafka-streams/pom.xml -DskipTests package
python examples/streaming-org/demo.py --runner-dir runtimes/kafka-streams/target
```

Lines 2 and 3 drop out. The paid transaction at exactly USD 200 passes both
filters. These examples show which payments reach Risk. Only the service
owners know which decisions would have led to cases.

## Check the proposed project in CI

Run these checks on the trusted project revision. Schema tests check assertion
structure and declared column names. Git review selects relevant tests without
running them.

```bash
streamt validate --strict -p examples/streaming-org
streamt test --type schema -p examples/streaming-org
streamt compile --dry-run -p examples/streaming-org
streamt plan --offline -p examples/streaming-org
```

The offline plan assumes a fresh deployment. It proposes creating only the
`payments.review-candidates.v1` topic and the `review_candidates` job.
The broker addresses and image digest are placeholders. No Kafka cluster,
Docker daemon, cloud account or credentials are needed for these checks.
