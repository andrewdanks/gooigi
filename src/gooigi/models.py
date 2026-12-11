"""Execution status models and Luigi-style ASCII summary formatter."""

from __future__ import annotations

from dataclasses import dataclass, field
from enum import StrEnum
from typing import Any

from gooigi.spec import TaskSpec


class TaskStatus(StrEnum):
    """Lifecycle status of a single task in a DAG execution."""

    PENDING = "PENDING"
    PENDING_DYNAMIC = "PENDING_DYNAMIC"
    RUNNING = "RUNNING"
    ALREADY_DONE = "ALREADY_DONE"
    SUCCEEDED = "SUCCEEDED"
    FAILED = "FAILED"
    UPSTREAM_FAILED = "UPSTREAM_FAILED"


@dataclass
class RunResult:
    """Result returned by the ``run`` activity.

    When a task dynamically yields dependencies that have not yet been resolved,
    the activity closes the generator and returns ``done=False`` with
    ``yielded_deps`` so both the Temporal worker activity slot and any logical
    resource lease are released while ``DAGWorkflow`` executes the yielded
    dependencies.
    """

    done: bool = True
    yielded_deps: list[TaskSpec] = field(default_factory=list)
    progress: dict[str, Any] | None = None


@dataclass
class TaskOutcome:
    """Recorded status and optional error message for a task."""

    task_id: str
    status: TaskStatus
    error: str | None = None


@dataclass
class TaskNodeSnapshot:
    """Detailed point-in-time snapshot of a single task node in a DAG run."""

    task_id: str
    label: str
    class_name: str
    module: str
    params: dict[str, Any] = field(default_factory=dict)
    status: TaskStatus = TaskStatus.PENDING
    error: str | None = None
    error_traceback: str | None = None
    task_queue: str = "default"
    resources: dict[str, int] = field(default_factory=dict)
    version: str | None = None
    effective_version: str | None = None
    started_at: str | None = None
    finished_at: str | None = None
    is_dynamic: bool = False


@dataclass
class DAGEdge:
    """Directed dependency edge: ``source`` depends on ``target``."""

    source: str
    target: str
    dynamic: bool = False


@dataclass
class DAGSnapshot:
    """Complete live DAG graph and task state for a workflow execution."""

    root_task_id: str
    nodes: dict[str, TaskNodeSnapshot] = field(default_factory=dict)
    edges: list[DAGEdge] = field(default_factory=list)
    resource_manager_id: str | None = None

    def to_summary(self) -> ExecutionSummary:
        """Project this snapshot into a compact :class:`ExecutionSummary`."""
        return ExecutionSummary(
            root_task_id=self.root_task_id,
            outcomes={
                tid: TaskOutcome(
                    task_id=node.task_id,
                    status=node.status,
                    error=node.error,
                )
                for tid, node in self.nodes.items()
            },
        )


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
    """Format an `ExecutionSummary` in a Luigi-style ASCII summary box."""
    header = "===== Execution Summary ====="
    total = len(summary.outcomes)

    already_done = summary.tasks_by_status(TaskStatus.ALREADY_DONE)
    succeeded = summary.tasks_by_status(TaskStatus.SUCCEEDED)
    failed = summary.tasks_by_status(TaskStatus.FAILED)
    upstream_failed = summary.tasks_by_status(TaskStatus.UPSTREAM_FAILED)
    running = summary.tasks_by_status(TaskStatus.RUNNING)
    pending_dynamic = summary.tasks_by_status(TaskStatus.PENDING_DYNAMIC)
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

    if pending_dynamic:
        lines.append(f"* {len(pending_dynamic)} PENDING_DYNAMIC:")
        for outcome in pending_dynamic:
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
    elif running or pending or pending_dynamic:
        lines.append("This progress is still in flight...")
    else:
        lines.append(
            "This progress looks :) because there were no failed tasks or missing dependencies"
        )
    lines.append("")
    lines.append(header)
    return "\n".join(lines)
