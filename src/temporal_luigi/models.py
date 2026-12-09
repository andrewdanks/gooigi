"""Execution status models and nostalgic Luigi ASCII summary formatter."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum


class TaskStatus(StrEnum):
    """Lifecycle status of a single task in a DAG execution."""

    PENDING = "PENDING"
    RUNNING = "RUNNING"
    ALREADY_DONE = "ALREADY_DONE"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UPSTREAM_FAILED = "UPSTREAM_FAILED"


@dataclass
class TaskOutcome:
    """Recorded status and optional error message for a task."""

    task_id: str
    status: TaskStatus
    error: str | None = None


@dataclass
class ExecutionSummary:
    """Aggregate report of all tasks encountered during a DAG execution."""

    root_task_id: str
    outcomes: dict[str, TaskOutcome] = field(default_factory=dict)

    def tasks_by_status(self, status: TaskStatus) -> list[TaskOutcome]:
        """Return all task outcomes with the given status."""
        return [o for o in self.outcomes.values() if o.status == status]

    def counts(self) -> dict[TaskStatus, int]:
        """Return a count of tasks per `TaskStatus`."""
        result = {status: 0 for status in TaskStatus}
        for outcome in self.outcomes.values():
            result[outcome.status] += 1
        return result

    def has_failures(self) -> bool:
        """Return `True` if any task failed or was blocked by an upstream failure."""
        return any(
            o.status in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED)
            for o in self.outcomes.values()
        )

    def succeeded(self) -> bool:
        """Return `True` when the DAG finished with no failed or blocked tasks."""
        return not self.has_failures()

    def format_ascii(self) -> str:
        """Render this summary as a Luigi-style ASCII execution summary box."""
        return format_execution_summary(self)


def format_execution_summary(summary: ExecutionSummary) -> str:
    """Format an `ExecutionSummary` in Luigi's classic ASCII summary box."""
    header = "===== Luigi Execution Summary ====="
    total = len(summary.outcomes)

    already_done = summary.tasks_by_status(TaskStatus.ALREADY_DONE)
    succeeded = summary.tasks_by_status(TaskStatus.SUCCEEDED)
    failed = summary.tasks_by_status(TaskStatus.FAILED)
    upstream_failed = summary.tasks_by_status(TaskStatus.UPSTREAM_FAILED)
    running = summary.tasks_by_status(TaskStatus.RUNNING)
    pending = summary.tasks_by_status(TaskStatus.PENDING)

    lines: list[str] = [header, ""]
    lines.append(f"Scheduled {total} task{'s' if total != 1 else ''} of which:")

    if already_done:
        lines.append(f"* {len(already_done)} ALREADY_DONE (already complete):")
        for outcome in already_done:
            lines.append(f"    - {outcome.task_id}")

    if succeeded:
        lines.append(f"* {len(succeeded)} SUCCEEDED:")
        for outcome in succeeded:
            lines.append(f"    - {outcome.task_id}")

    if running:
        lines.append(f"* {len(running)} RUNNING:")
        for outcome in running:
            lines.append(f"    - {outcome.task_id}")

    if pending:
        lines.append(f"* {len(pending)} PENDING:")
        for outcome in pending:
            lines.append(f"    - {outcome.task_id}")

    if failed:
        lines.append(f"* {len(failed)} FAILED:")
        for outcome in failed:
            detail = f" ({outcome.error})" if outcome.error else ""
            lines.append(f"    - {outcome.task_id}{detail}")

    if upstream_failed:
        lines.append(f"* {len(upstream_failed)} UPSTREAM_FAILED:")
        for outcome in upstream_failed:
            lines.append(f"    - {outcome.task_id}")

    lines.append("")
    if failed or upstream_failed:
        lines.append("This progress looks :( because there were failed tasks")
    elif running or pending:
        lines.append("This progress is still in flight...")
    else:
        lines.append(
            "This progress looks :) because there were no failed tasks or missing dependencies"
        )
    lines.append("")
    lines.append(header)
    return "\n".join(lines)
