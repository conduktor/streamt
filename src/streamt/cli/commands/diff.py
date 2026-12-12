"""streamt diff command — compare declared vs deployed state."""

from __future__ import annotations

from pathlib import Path
from typing import Optional

import click

from streamt.cli.helpers import (
    close_deployers,
    get_project_path,
    handle_parse_error,
    make_formatter,
    make_kafka_deployer,
)
from streamt.output import StructuredError


@click.command("diff")
@click.option("--project-dir", "-p", type=click.Path(), help="Path to project directory")
@click.option(
    "--env",
    "-e",
    "environment",
    help="Committed environment in Git mode. Live mode defaults to STREAMT_ENV.",
)
@click.option("--base", help="Base Git commit or local ref. Requires --head.")
@click.option("--head", help="Proposed Git commit or local ref. Requires --base.")
@click.option("--markdown", is_flag=True, help="Print a Git review for a pull request summary.")
@click.option(
    "--model", "selected_model", help="Replay one Kafka Streams model on synthetic boundary cases."
)
@click.option(
    "--events", type=click.Path(path_type=Path), help="Also replay a local JSONL fixture."
)
@click.option(
    "--runner-dir",
    type=click.Path(path_type=Path),
    help="Trusted built Java target directory for replay.",
)
@click.option(
    "--fail-on",
    type=click.Choice(["breaking", "unowned", "untested", "output-change"]),
    multiple=True,
    help="Exit 3 when a selected Git review policy fails. Repeatable.",
)
@click.pass_context
def diff_resources(
    ctx: click.Context,
    project_dir: Optional[str],
    environment: Optional[str],
    base: str | None,
    head: str | None,
    markdown: bool,
    selected_model: str | None,
    events: Path | None,
    runner_dir: Path | None,
    fail_on: tuple[str, ...],
) -> None:
    """Compare with Kafka, or review two local commits offline using --base and --head."""
    if (
        markdown
        or fail_on
        or any(v is not None for v in (base, head, selected_model, events, runner_dir))
    ):
        from streamt.review import ReviewError
        from streamt.review.report import review

        fmt = make_formatter(ctx, "diff")
        try:
            if markdown and fmt.format == "json":
                raise ReviewError("Choose either --markdown or JSON output.")
            report = review(
                Path(project_dir or "."),
                base,
                head,
                environment,
                selected_model,
                runner_dir,
                events,
                fail_on,
            )
        except ReviewError as exc:
            fmt.add_error(StructuredError(code="GIT_REVIEW_ERROR", message=str(exc)))
            if fmt.format == "text":
                click.echo(f"Error: {exc}", err=True)
            fmt.flush()
            ctx.exit(1)
        if fmt.format == "json":
            fmt.set_data(report.data())
            if report.rejected_by:
                fmt.add_error(
                    StructuredError(
                        code="REVIEW_BLOCKED", message="Review policy rejected this change."
                    )
                )
            fmt.flush()
        elif not fmt.quiet:
            click.echo(report.render(markdown=markdown))
        if report.rejected_by:
            ctx.exit(3)
        return

    if project_dir is not None:
        click.Path(exists=True).convert(project_dir, None, ctx)
    from streamt.core.parser import EnvVarError, ParseError, ProjectParser

    fmt = make_formatter(ctx, "diff")

    try:
        project_path = get_project_path(project_dir)
        parser = ProjectParser(project_path, environment=environment)
        project = parser.parse()
    except (EnvVarError, ParseError) as e:
        handle_parse_error(fmt, e, "PARSE_ERROR")
        return

    kd = make_kafka_deployer(project, fmt)
    if not kd:
        fmt.print_warning("Kafka not reachable — skipping diff")
        fmt.set_data({"resources": [], "warning": "kafka_unavailable"})
        fmt.flush()
        return

    resources: list[dict[str, object]] = []
    try:
        for model in project.models:
            tc = model.get_topic_config()
            topic_name = tc.name if tc and tc.name else model.name
            entry: dict[str, object] = {"type": "model", "name": model.name, "topic": topic_name}
            state = kd.get_topic_state(topic_name)
            if not state.exists:
                entry["status"] = "not_deployed"
                fmt.print(f"[yellow]{model.name}: not deployed[/yellow]")
            else:
                diffs: list[dict[str, object]] = []
                desired_p = tc.partitions if tc and tc.partitions else None
                if desired_p and state.partitions != desired_p:
                    diffs.append(
                        {"field": "partitions", "declared": desired_p, "actual": state.partitions}
                    )
                desired_rf = tc.replication_factor if tc and tc.replication_factor else None
                if desired_rf and state.replication_factor != desired_rf:
                    diffs.append(
                        {
                            "field": "replication_factor",
                            "declared": desired_rf,
                            "actual": state.replication_factor,
                        }
                    )
                entry["status"] = "drift" if diffs else "in_sync"
                entry["diffs"] = diffs
                if diffs:
                    fmt.print(f"[yellow]{model.name}: drift[/yellow]")
                    for d in diffs:
                        fmt.print(f"  {d['field']}: declared={d['declared']} actual={d['actual']}")
                else:
                    fmt.print(f"[green]{model.name}: in sync[/green]")
            resources.append(entry)

        for source in project.sources:
            entry = {"type": "source", "name": source.name, "topic": source.topic}
            state = kd.get_topic_state(source.topic)
            entry["exists"] = state.exists
            if state.exists:
                entry["partitions"] = state.partitions
                fmt.print(f"[green]{source.name}: exists (partitions: {state.partitions})[/green]")
            else:
                fmt.print(f"[red]{source.name}: topic not found[/red]")
            resources.append(entry)
    except Exception as e:
        fmt.add_error(StructuredError(code="DIFF_ERROR", message=str(e)))
        fmt.print_error(str(e))
    finally:
        close_deployers(kd)

    fmt.set_data({"resources": resources})
    fmt.flush()
