# Which orders would leave the fraud feed?

Raising the minimum paid order from 100 to 200 leaves the output schema
unchanged. On seven synthetic inputs, the declared consumer `fraud_app`
(`payments-team`) would see two orders instead of four. `large-paid` (150)
and `paid-199` drop out. `paid-200` and `paid-250` still pass.

For the [full cross-team workflow](../../examples/streaming-org/README.md),
start with `python examples/streaming-org/demo.py`. To reproduce a boundary
case missed by all four starter fixtures, run the installed
`streamt diff` on temporary Git commits after the Maven build below.

```bash
python experiments/filter-impact/review.py --external --runner-dir runtimes/kafka-streams/target
```

The script also verifies the default report, both CI rejection modes used in
this example, isolation from dirty edits and rejection of a report as an apply
plan. Omit `--external` for a managed input. The original fixed demo below
continues to work without Git.

From the checkout, use an editable streamt install, a JDK 17+ and Maven.
Build the maintained runner once, and rebuild it after runner changes.

```bash
python -m pip install -e .
mvn -q -f runtimes/kafka-streams/pom.xml -DskipTests package
python experiments/filter-impact/run.py
python experiments/filter-impact/run.py --before 200 --after 100
```

The script renders the Kafka Streams starter in a temporary directory and
compiles both versions with streamt. The runner's Java `Plan.transform`
evaluates each version against the same four starter events plus paid orders
of 199, 200 and 250. Only the two non-negative BIGINT thresholds are configurable.

This offline experiment compares sample outputs. It has no Git or live
infrastructure access. An order leaving this sample does not retract past
events or establish a failure in the declared application.

With development dependencies installed, run
`python -m pytest -q experiments/filter-impact` to check both directions and
an unchanged threshold.
