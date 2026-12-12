"""One offline comparison, rendered as a CLI report, Markdown or versioned JSON."""

from __future__ import annotations

from dataclasses import asdict, dataclass
from pathlib import Path
from typing import TYPE_CHECKING

from streamt.review import ReviewError
from streamt.review.compare import Comparison, compare
from streamt.review.git import read_trees
from streamt.review.snapshot import parse_snapshot

if TYPE_CHECKING:
    from streamt.review.replay import Replay, Results


@dataclass(frozen=True)
class Report:
    base: str
    head: str
    base_project: str | None
    head_project: str | None
    environment: str | None
    declarations: Comparison
    replay: Replay | None
    rejected_by: list[str]

    def data(self) -> dict[str, object]:
        return {"kind": "declared_git", "version": 1, **asdict(self)}

    def render(self, *, markdown: bool) -> str:
        comparison = self.declarations
        title = "streamt · " + (self.head_project or self.base_project or "")
        if self.environment:
            title += f" ({self.environment})"
        lines = [
            f"{self.base[:12]} -> {self.head[:12]}",
            "Declared dependencies only. Live consumers and deployment readiness are unknown.",
        ]
        if self.rejected_by:
            lines.append("Review blocked by " + ", ".join(self.rejected_by))
        selection = comparison.selection
        if selection.owners:
            lines.append("\nReview with")
            for team, resources in selection.owners.items():
                lines.append(f"  {team}  {', '.join(resources)}")
        if selection.unowned_applications:
            lines.append(
                "  Missing application owner  " + ", ".join(selection.unowned_applications)
            )
        if selection.tests or selection.untested_models:
            lines.append("\nRelevant tests in head (not executed)")
            for test in selection.tests:
                lines.append(f"  {test.target}  {test.kind}  {test.name}")
            if selection.untested_models:
                lines.append("  No test with assertions  " + ", ".join(selection.untested_models))
        if comparison.breakages:
            lines.append("\nDeclared breakages")
            for item in comparison.breakages:
                issue = item.issue
                column = f" ({issue.column})" if issue.column else ""
                lines.append(
                    f"  {item.status}  {issue.resource} needs {issue.dependency}  {issue.reason}{column}"
                )
        if self.replay:
            schema = "changed" if self.replay.output_schema_changed else "unchanged"
            lines.append(f"\nJava replay · {self.replay.model} · output schema {schema}")
            lines.extend(_observed("JSONL lines", self.replay.fixtures))
            lines.extend(_observed("Generated cases", self.replay.generated))
            lines.extend(f"    {example}" for example in self.replay.boundary_examples)
            lines.append("  These observations apply only to the tested inputs.")
        lines.append("\nDeclaration changes")
        if not comparison.changes:
            lines.append("  No changes detected in supported declarations.")
        for change in comparison.changes:
            fields = ", ".join(change.fields)
            notes = ", ".join(change.reasons)
            tail = f"  {fields} ({notes})" if fields else ""
            lines.append(f"  {change.action}  {change.resource}{tail}")
        if comparison.impacts:
            lines.append("\nPotential downstream impact")
            paths: dict[tuple[tuple[str, ...], str | None], list[str]] = {}
            for effect in comparison.impacts:
                paths.setdefault((effect.path, effect.owner), []).append(effect.side)
            for (path, owner), sides in paths.items():
                label = f"  owner {owner}" if owner else ""
                lines.append(f"  {'/'.join(sides)}  {' -> '.join(path)}{label}")
        elif comparison.changes:
            lines.append("\nNo downstream path found in the declared graph.")
        if comparison.coverage_gaps:
            lines.append("\nCoverage gaps")
            lines.extend(f"  {gap}" for gap in comparison.coverage_gaps)
        body = "\n".join(lines)
        if markdown:
            # Every displayed identifier is allowlisted. The code block also
            # prevents owner email addresses and resource names becoming markup.
            return f"## {title}\n\n```text\n{body}\n```"
        return f"{title}\n{body}"


def _observed(label: str, result: Results) -> list[str]:
    if not result.total:
        return []
    lines = [
        f"  {label} ({result.total})  emitted {result.emitted_before} -> {result.emitted_after}"
    ]
    for name in ("added", "removed", "changed"):
        positions = getattr(result, name)
        if positions:
            suffix = " ... (see JSON for all)" if len(positions) > 12 else ""
            lines.append(f"    {name}  " + ", ".join(map(str, positions[:12])) + suffix)
    if not result.differs:
        lines.append("    No output differences observed.")
    return lines


def review(
    directory: Path,
    base: str | None,
    head: str | None,
    environment: str | None,
    model: str | None,
    runner_dir: Path | None,
    events: Path | None,
    fail_on: tuple[str, ...],
) -> Report:
    if not base or not head:
        raise ReviewError("Git review requires both --base and --head.")
    if (model is not None or runner_dir is not None or events or "output-change" in fail_on) and (
        not model or not runner_dir
    ):
        raise ReviewError("Replay requires --model and a trusted --runner-dir together.")
    before, after = read_trees(directory, base, head)
    old = parse_snapshot(before.files, environment)
    new = parse_snapshot(after.files, environment)
    result = compare(old, new)
    observed = None
    if model and runner_dir:
        from streamt.review.replay import replay

        observed = replay(old, new, model, runner_dir, events)
    rejected = []
    if "breaking" in fail_on and any(b.status == "new" for b in result.breakages):
        rejected.append("breaking")
    if "unowned" in fail_on and result.selection.unowned_applications:
        rejected.append("unowned")
    if "untested" in fail_on and result.selection.untested_models:
        rejected.append("untested")
    if (
        "output-change" in fail_on
        and observed
        and (observed.fixtures.differs or observed.generated.differs)
    ):
        rejected.append("output-change")
    return Report(
        before.commit,
        after.commit,
        old.project if old else None,
        new.project if new else None,
        environment,
        result,
        observed,
        rejected,
    )
