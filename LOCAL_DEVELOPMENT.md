# Local Development

## Start without infrastructure

Use Python 3.10–3.14 from the repository root. The package checks use pip
inside the current interpreter's environment.

```bash
python3 -m venv .venv
source .venv/bin/activate
python -m pip install -e '.[dev,docs,postgres]' build
python -m pytest -q tests/unit tests/scenarios tests/package/test_kafka_streams_public_cli_harness.py
ruff check src tests
python scripts/check_mypy_baseline.py
mkdocs build --strict
```

For a review spanning multiple teams, use Git with `--no-lazy-fetch` support on a POSIX system.
Both demos construct temporary Git histories outside the checkout.

```bash
streamt demo
streamt demo --scenario contract
python experiments/filter-impact/review.py --external
```

With a JDK 17+ and Maven, compare the starter's two filters on identical
inputs. The initial Maven build downloads dependencies.

```bash
mvn -q -f runtimes/kafka-streams/pom.xml package
python experiments/filter-impact/run.py
python experiments/filter-impact/review.py --runner-dir runtimes/kafka-streams/target
streamt demo --runner-dir runtimes/kafka-streams/target
python -m pytest -q experiments/filter-impact
```

## Run the Kafka experiments

Start a local Docker daemon with Buildx. Each probe creates its own
disposable infrastructure on a random loopback port. The
[historical proof](experiments/kafka-streams/README.md) uses a separate JVM
runner and pinned Python dependencies. The maintained runner and public CLI
use the same packaged Java sources.

```bash
python -m pip install -r experiments/kafka-streams/requirements.txt
python experiments/kafka-streams/run_proof.py

evidence=$(mktemp -d)
broker=apache/kafka@sha256:77e3df9054047a88b520d0cc46e16696d3b22022e1d580aeccd2632df6532837
postgres=postgres@sha256:96d56f7f57c6aacd1fcb908bc83b345ec5f83231ee486dd66a1baadce274db88
docker pull "$broker"
docker pull "$postgres"
streamt -o json runtime build --timeout 900 > "$evidence/image.json"
image=$(python -c 'import json,sys; print(json.load(open(sys.argv[1]))["data"]["image"])' "$evidence/image.json")
python runtimes/kafka-streams/acceptance.py --image "$image"
python tests/package/kafka_streams_review_probe.py --checkout "$PWD" --mode source \
  --image "$image" --evidence-dir "$evidence/review"
python tests/package/kafka_streams_public_cli_probe.py \
  --checkout "$PWD" --mode source --image "$image" --evidence-dir "$evidence/local"
python tests/package/kafka_streams_postgres_cli_probe.py \
  --checkout "$PWD" --mode source --image "$image" --postgres-image "$postgres" \
  --evidence-dir "$evidence/postgres"
```

Build the JVM runner with Maven first for the three-partition review probe.
It compares offline predictions with [committed Kafka outputs](tests/package/verification/kafka-streams-review.json)
through two reviewed updates. Keep raw logs and worker files private. Compare the results to the
[reviewed CLI evidence](tests/package/verification/kafka-streams-public-cli.json).
For the isolated wheel procedure see the `kafka-streams-installed-journey`
job in [CI](.github/workflows/ci.yml).

## Optional integration stack

The broader integration tests use the Docker Compose stack. Start it only
when working on those services.

```bash
docker compose up -d
```

### Services

- **Kafka** (KRaft): localhost:9092
- **Schema Registry**: localhost:8081
- **Flink UI**: localhost:8082
- **Connect**: localhost:8083
- **Conduktor Console**: localhost:8080 (admin@localhost / Admin123!)

## Documentation

To work on the documentation locally:

```bash
# Install docs dependencies
pip install -e ".[docs]"

# Serve locally
mkdocs serve
```

The homepage, first review, blog and reference docs are built together.
The site uses the configured GitHub Pages project path. The Jinja templates
and build hooks live in `web/`. The landing page renders saved CLI output,
so the static build alone requires no cluster or Java runtime.

Check the links, metadata, RSS, sitemap, exported demo and report parity.
Use the same Java build as CI to recompute the optional replay.

```bash
mkdocs build --strict
mvn -B -q -f runtimes/kafka-streams/pom.xml -DskipTests package
python scripts/check_site.py --runner-dir runtimes/kafka-streams/target
```

When the example intentionally changes, regenerate the reports, review
the actual event differences and update the accompanying text and checks.

```bash
streamt -o json demo > docs/assets/reviews/filter.json
streamt -o json demo --scenario contract > docs/assets/reviews/contract.json
streamt -o json demo --runner-dir runtimes/kafka-streams/target > docs/assets/reviews/replay.json
```

New posts in `docs/blog/` use `template: article.html` and a unique title,
description, category, ISO publication date and slug matching the filename.
Add a navigation entry in `mkdocs.yml`, a matching WebP in `docs/assets/images/`
and a 1200 × 630 PNG named `<slug>-social.png`. The homepage, related reading
and RSS feed are generated from those posts.

## Project Structure

```
streamt/
├── src/streamt/
│   ├── cli/                # CLI commands
│   ├── core/
│   │   ├── models.py       # Pydantic models
│   │   ├── parser.py       # YAML parser
│   │   ├── validator.py    # Validation rules
│   │   └── dag.py          # DAG builder
│   ├── compiler/           # Artifact generation
│   ├── deployer/           # Kafka, Flink, Connect
│   └── testing/            # Test runner
├── docs/                   # Documentation site
├── tests/                  # Test suite
└── examples/               # Example projects
```
