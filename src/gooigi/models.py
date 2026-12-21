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
    """Result returned by the `run` activity.

    When a task dynamically yields dependencies that have not yet been resolved,
    the activity closes the generator and returns `done=False` with
    `yielded_deps` so both the Temporal worker activity slot and any logical
    resource lease are released while `DAGWorkflow` executes the yielded
    dependencies.

    Attributes:
        done: `True` when `task.run()` finished; `False` when suspended on
            newly yielded dynamic dependencies.
        yielded_deps: Serialized specs of dynamic dependencies to execute
            before resuming the task.
        progress: Latest progress/checkpoint dict to forward into the next wave.
    """

    done: bool = True
    yielded_deps: list[TaskSpec] = field(default_factory=list)
    progress: dict[str, Any] | None = None


@dataclass
class TaskOutcome:
    """Recorded status and optional error message for a single task.

    Attributes:
        task_id: Canonical identifier returned by `TaskSpec.task_id()`.
        status: Current or terminal `TaskStatus` for this task.
        error: Truncated error summary if the task failed, else `None`.
    """

    task_id: str
    status: TaskStatus
    error: str | None = None


@dataclass
class TaskNodeSnapshot:
    """Detailed point-in-time snapshot of a single task node in a DAG run.

    Attributes:
        task_id: Canonical task identifier (`module.Class:<hash>`).
        label: Concise human-readable label (e.g., `FetchBoxScore(game_id='1')`).
        class_name: Task class name.
        module: Python module path defining the task class.
        params: JSON-encoded task parameters.
        status: Current or terminal `TaskStatus`.
        error: Truncated error message when `status` is `FAILED`.
        error_traceback: Formatted Python traceback chain, if available.
        task_queue: Effective Temporal task queue used for the task.
        resources: Logical resource units declared on `TaskConfig.resources`.
        version: Task's own declared `TaskConfig.version`, if set.
        effective_version: Computed cascading Merkle version hash, if active.
        started_at: ISO-8601 UTC timestamp when the task entered `RUNNING`.
        finished_at: ISO-8601 UTC timestamp when the task reached a terminal status.
        is_dynamic: `True` if the task was discovered via dynamic `yield`.
    """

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
    """Directed dependency edge where `source` depends on `target`.

    Attributes:
        source: Downstream (dependent) `task_id`.
        target: Upstream (required) `task_id`.
        dynamic: `True` if discovered via dynamic `yield` inside `run()`.
    """

    source: str
    target: str
    dynamic: bool = False


@dataclass
class DAGSnapshot:
    """Complete live DAG graph and task state for a workflow execution.

    Attributes:
        root_task_id: Canonical `task_id` of the DAG's root task.
        nodes: Mapping of `task_id` to `TaskNodeSnapshot`.
        edges: Directed dependency edges (`source` depends on `target`).
        resource_manager_id: Workflow ID of the `ResourceManagerWorkflow`, if used.
    """

    root_task_id: str
    nodes: dict[str, TaskNodeSnapshot] = field(default_factory=dict)
    edges: list[DAGEdge] = field(default_factory=list)
    resource_manager_id: str | None = None

    def to_summary(self) -> ExecutionSummary:
        """Project this snapshot into a compact `ExecutionSummary`."""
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
    """Aggregate report of all tasks encountered during a DAG execution.

    Attributes:
        root_task_id: Canonical `task_id` of the DAG's root task.
        outcomes: Mapping of `task_id` to its `TaskOutcome`.
    """

    root_task_id: str
    outcomes: dict[str, TaskOutcome] = field(default_factory=dict)

    def tasks_by_status(self, status: TaskStatus) -> list[TaskOutcome]:
        """Return all task outcomes matching `status`."""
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


_SUMMARY_SECTIONS: tuple[tuple[TaskStatus, str, bool], ...] = (
    (TaskStatus.ALREADY_DONE, "ALREADY_DONE (already complete)", False),
    (TaskStatus.SUCCEEDED, "SUCCEEDED", False),
    (TaskStatus.RUNNING, "RUNNING", False),
    (TaskStatus.PENDING_DYNAMIC, "PENDING_DYNAMIC", False),
    (TaskStatus.PENDING, "PENDING", False),
    (TaskStatus.FAILED, "FAILED", True),
    (TaskStatus.UPSTREAM_FAILED, "UPSTREAM_FAILED", False),
)


def format_execution_summary(summary: ExecutionSummary) -> str:
    """Format an `ExecutionSummary` in a Luigi-style ASCII summary box.

    Args:
        summary: The execution summary to format.

    Returns:
        Multi-line human-readable ASCII summary string.
    """
    header = "===== Execution Summary ====="
    total = len(summary.outcomes)
    by_status = {status: summary.tasks_by_status(status) for status in TaskStatus}

    lines: list[str] = [header, ""]
    lines.append(f"Scheduled {total} task{'s' if total != 1 else ''} of which:")

    for status, label, show_error in _SUMMARY_SECTIONS:
        items = by_status[status]
        if not items:
            continue
        lines.append(f"* {len(items)} {label}:")
        for outcome in items:
            detail = f" ({outcome.error})" if show_error and outcome.error else ""
            lines.append(f"    - {outcome.task_id}{detail}")

    lines.append("")
    if by_status[TaskStatus.FAILED] or by_status[TaskStatus.UPSTREAM_FAILED]:
        lines.append("This progress looks :( because there were failed tasks")
    elif (
        by_status[TaskStatus.RUNNING]
        or by_status[TaskStatus.PENDING]
        or by_status[TaskStatus.PENDING_DYNAMIC]
    ):
        lines.append("This progress is still in flight...")
    else:
        lines.append(
            "This progress looks :) because there were no failed tasks or missing dependencies"
        )
    lines.append("")
    lines.append(header)
    return "\n".join(lines)
