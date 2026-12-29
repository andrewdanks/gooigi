"""Execution status models and execution summary formatter."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, datetime
from enum import StrEnum
from typing import Any

from gooigi.spec import TaskSpec


def _parse_iso_datetime(value: str | None) -> datetime | None:
    if not value:
        return None
    try:
        dt = datetime.fromisoformat(value)
    except ValueError:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC)
    return dt


def _duration_between(started_at: str | None, finished_at: str | None) -> float | None:
    start = _parse_iso_datetime(started_at)
    end = _parse_iso_datetime(finished_at)
    if start is None or end is None:
        return None
    return max(0.0, (end - start).total_seconds())


def _format_duration(seconds: float) -> str:
    """Format a non-negative duration in seconds concisely (matching the Web UI)."""
    secs = max(0.0, seconds)
    if secs == 0.0:
        return "0ms"
    if secs < 0.001:
        return "<1ms"
    if secs < 1.0:
        ms = round(secs * 1000)
        if ms >= 1000:
            return "1.0s"
        return f"{ms}ms"
    if secs < 60.0:
        rounded = round(secs, 1)
        if rounded >= 60.0:
            return "1m 0s"
        return f"{rounded:.1f}s"
    total_secs = int(secs)
    mins, rem_s = divmod(total_secs, 60)
    if mins < 60:
        return f"{mins}m {rem_s}s"
    hrs, rem_m = divmod(mins, 60)
    return f"{hrs}h {rem_m}m"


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
    """Recorded status and optional metadata for a single task.

    Attributes:
        task_id: Canonical identifier returned by `TaskSpec.task_id()`.
        status: Current or terminal `TaskStatus` for this task.
        error: Truncated error summary if the task failed, else `None`.
        label: Human-readable task display name (e.g. `DailyReport(date='2026-01-15')`).
        started_at: ISO-8601 UTC timestamp when the task entered `RUNNING`.
        finished_at: ISO-8601 UTC timestamp when the task reached a terminal status.
    """

    task_id: str
    status: TaskStatus
    error: str | None = None
    label: str | None = None
    started_at: str | None = None
    finished_at: str | None = None

    @property
    def duration_seconds(self) -> float | None:
        """Elapsed execution time in seconds when both timestamps are recorded."""
        return _duration_between(self.started_at, self.finished_at)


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

    def to_summary(
        self,
        *,
        started_at: str | None = None,
        finished_at: str | None = None,
    ) -> ExecutionSummary:
        """Project this snapshot into a compact `ExecutionSummary`."""
        return ExecutionSummary(
            root_task_id=self.root_task_id,
            outcomes={
                tid: TaskOutcome(
                    task_id=node.task_id,
                    status=node.status,
                    error=node.error,
                    label=node.label,
                    started_at=node.started_at,
                    finished_at=node.finished_at,
                )
                for tid, node in self.nodes.items()
            },
            started_at=started_at,
            finished_at=finished_at,
        )


@dataclass
class ExecutionSummary:
    """Aggregate report of all tasks encountered during a DAG execution.

    Attributes:
        root_task_id: Canonical `task_id` of the DAG's root task.
        outcomes: Mapping of `task_id` to its `TaskOutcome`.
        started_at: Optional ISO-8601 UTC timestamp when the DAG run started.
        finished_at: Optional ISO-8601 UTC timestamp when the DAG run finished.
    """

    root_task_id: str
    outcomes: dict[str, TaskOutcome] = field(default_factory=dict)
    started_at: str | None = None
    finished_at: str | None = None

    @property
    def duration_seconds(self) -> float | None:
        """Total elapsed duration of this DAG run in seconds, if timestamps are available."""
        direct = _duration_between(self.started_at, self.finished_at)
        if direct is not None:
            return direct
        if any(
            o.status
            in (TaskStatus.RUNNING, TaskStatus.PENDING, TaskStatus.PENDING_DYNAMIC)
            for o in self.outcomes.values()
        ):
            return None
        starts = [
            dt
            for o in self.outcomes.values()
            if (dt := _parse_iso_datetime(o.started_at)) is not None
        ]
        ends = [
            dt
            for o in self.outcomes.values()
            if (dt := _parse_iso_datetime(o.finished_at)) is not None
        ]
        if starts and ends:
            return max(0.0, (max(ends) - min(starts)).total_seconds())
        return None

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

    def format(
        self,
        *,
        color: bool = False,
        verbose: bool = False,
        width: int = 72,
    ) -> str:
        """Render this summary as a formatted Gooigi execution report."""
        return format_execution_summary(
            self,
            color=color,
            verbose=verbose,
            width=width,
        )

    def __str__(self) -> str:
        return self.format()


_ANSI_RESET = "\x1b[0m"
_ANSI_BOLD = "\x1b[1m"
_ANSI_DIM = "\x1b[2m"
_ANSI_RED = "\x1b[31m"
_ANSI_GREEN = "\x1b[32m"
_ANSI_YELLOW = "\x1b[33m"
_ANSI_MAGENTA = "\x1b[35m"
_ANSI_CYAN = "\x1b[36m"


def _style(text: str, *codes: str, color: bool) -> str:
    if not color or not codes:
        return text
    return f"{''.join(codes)}{text}{_ANSI_RESET}"


def _align_pair(
    left_plain: str,
    left_styled: str,
    right_plain: str | None,
    right_styled: str | None,
    width: int,
) -> str:
    if not right_plain or right_styled is None:
        return left_styled
    gap = max(2, width - len(left_plain) - len(right_plain))
    return f"{left_styled}{' ' * gap}{right_styled}"


@dataclass(frozen=True)
class _SectionSpec:
    status: TaskStatus
    glyph: str
    title: str
    short_label: str
    ansi: str
    default_cap: int | None
    show_error: bool = False
    dim_name: bool = False
    sort_slowest_when_capped: bool = False


_SUMMARY_SECTIONS: tuple[_SectionSpec, ...] = (
    _SectionSpec(
        status=TaskStatus.FAILED,
        glyph="✗",
        title="Failed",
        short_label="failed",
        ansi=_ANSI_RED,
        default_cap=None,
        show_error=True,
    ),
    _SectionSpec(
        status=TaskStatus.UPSTREAM_FAILED,
        glyph="!",
        title="Upstream Failed",
        short_label="upstream failed",
        ansi=_ANSI_YELLOW,
        default_cap=15,
        show_error=True,
    ),
    _SectionSpec(
        status=TaskStatus.RUNNING,
        glyph="●",
        title="Running",
        short_label="running",
        ansi=_ANSI_CYAN,
        default_cap=None,
    ),
    _SectionSpec(
        status=TaskStatus.PENDING_DYNAMIC,
        glyph="↻",
        title="Pending Dynamic",
        short_label="pending dynamic",
        ansi=_ANSI_MAGENTA,
        default_cap=None,
    ),
    _SectionSpec(
        status=TaskStatus.PENDING,
        glyph="◌",
        title="Pending",
        short_label="pending",
        ansi=_ANSI_DIM,
        default_cap=10,
        dim_name=True,
    ),
    _SectionSpec(
        status=TaskStatus.SUCCEEDED,
        glyph="✓",
        title="Succeeded",
        short_label="succeeded",
        ansi=_ANSI_GREEN,
        default_cap=10,
        sort_slowest_when_capped=True,
    ),
    _SectionSpec(
        status=TaskStatus.ALREADY_DONE,
        glyph="⊘",
        title="Already Done",
        short_label="already done",
        ansi=_ANSI_DIM,
        default_cap=5,
        dim_name=True,
    ),
)


def format_execution_summary(
    summary: ExecutionSummary,
    *,
    color: bool = False,
    verbose: bool = False,
    width: int = 72,
) -> str:
    """Format an `ExecutionSummary` as a structured Gooigi execution report.

    Failures and active tasks appear first so actionable problems are never
    buried on large DAGs. When `verbose=False`, large lists of succeeded,
    already-done, pending, and upstream-failed tasks are capped with an
    overflow count (showing the slowest succeeded tasks when durations are
    available).

    Args:
        summary: The execution summary to format.
        color: Emit ANSI terminal color codes when `True`. Defaults to `False`
            so error messages, logs, and Web UI output stay plain text.
        verbose: When `True`, display every task in every section without
            capping.
        width: Target column width for the divider and right-aligned durations.

    Returns:
        Multi-line human-readable summary string.
    """
    eff_width = max(40, width)
    total = len(summary.outcomes)
    by_status = {status: summary.tasks_by_status(status) for status in TaskStatus}

    if by_status[TaskStatus.FAILED] or by_status[TaskStatus.UPSTREAM_FAILED]:
        overall_glyph, overall_status, overall_ansi = "✗", "FAILED", _ANSI_RED
    elif by_status[TaskStatus.RUNNING] or by_status[TaskStatus.PENDING_DYNAMIC]:
        overall_glyph, overall_status, overall_ansi = "●", "RUNNING", _ANSI_CYAN
    elif by_status[TaskStatus.PENDING]:
        overall_glyph, overall_status, overall_ansi = "◌", "PENDING", _ANSI_DIM
    else:
        overall_glyph, overall_status, overall_ansi = "✓", "SUCCEEDED", _ANSI_GREEN

    title_plain = f"{overall_glyph} Gooigi Run · {overall_status}"
    title_styled = _style(title_plain, _ANSI_BOLD, overall_ansi, color=color)
    run_dur = (
        _format_duration(summary.duration_seconds)
        if summary.duration_seconds is not None
        else None
    )
    run_dur_styled = (
        _style(run_dur, _ANSI_DIM, color=color) if run_dur is not None else None
    )

    lines: list[str] = [
        _align_pair(title_plain, title_styled, run_dur, run_dur_styled, eff_width),
        _style("─" * eff_width, _ANSI_DIM, color=color),
    ]

    root_outcome = summary.outcomes.get(summary.root_task_id)
    root_label = (
        root_outcome.label
        if root_outcome is not None and root_outcome.label
        else summary.root_task_id
    )
    if root_label:
        lines.append(f"{_style('Root    ', _ANSI_DIM, color=color)}{root_label}")

    sep = _style(" · ", _ANSI_DIM, color=color)
    count_parts: list[str] = [f"{total} total"]
    for spec in _SUMMARY_SECTIONS:
        n = len(by_status[spec.status])
        if n > 0:
            count_parts.append(
                _style(f"{n} {spec.short_label}", spec.ansi, color=color)
            )
    lines.append(f"{_style('Tasks   ', _ANSI_DIM, color=color)}{sep.join(count_parts)}")

    for spec in _SUMMARY_SECTIONS:
        items = by_status[spec.status]
        if not items:
            continue

        cap = None if verbose else spec.default_cap
        is_capped = cap is not None and len(items) > cap
        showing_slowest = False

        if is_capped:
            assert cap is not None
            if spec.sort_slowest_when_capped and any(
                o.duration_seconds is not None for o in items
            ):
                shown = sorted(
                    items,
                    key=lambda o: (
                        o.duration_seconds is None,
                        -(o.duration_seconds or 0.0),
                    ),
                )[:cap]
                showing_slowest = True
            else:
                shown = items[:cap]
        else:
            shown = items

        count_suffix = (
            f"({len(items)}, slowest {cap})" if showing_slowest else f"({len(items)})"
        )
        section_header = (
            f"{_style(f'{spec.glyph} {spec.title}', _ANSI_BOLD, spec.ansi, color=color)}"
            f" {_style(count_suffix, _ANSI_DIM, color=color)}"
        )
        lines.extend(["", section_header])

        for outcome in shown:
            name = outcome.label or outcome.task_id
            left_plain = f"  {spec.glyph} {name}"
            styled_glyph = _style(spec.glyph, spec.ansi, color=color)
            styled_name = (
                _style(name, _ANSI_DIM, color=color) if spec.dim_name else name
            )
            left_styled = f"  {styled_glyph} {styled_name}"

            task_dur = (
                _format_duration(outcome.duration_seconds)
                if outcome.duration_seconds is not None
                else None
            )
            task_dur_styled = (
                _style(task_dur, _ANSI_DIM, color=color)
                if task_dur is not None
                else None
            )
            lines.append(
                _align_pair(
                    left_plain, left_styled, task_dur, task_dur_styled, eff_width
                )
            )

            if spec.show_error and outcome.error:
                err_lines = [
                    ln.rstrip()
                    for ln in outcome.error.strip().splitlines()
                    if ln.strip()
                ]
                for idx, err_line in enumerate(err_lines):
                    styled_err = _style(err_line, spec.ansi, color=color)
                    if idx == 0:
                        branch = _style("└", _ANSI_DIM, spec.ansi, color=color)
                        lines.append(f"    {branch} {styled_err}")
                    else:
                        lines.append(f"      {styled_err}")

        if is_capped:
            remaining = len(items) - len(shown)
            overflow = f"  … +{remaining} more {spec.short_label}"
            lines.append(_style(overflow, _ANSI_DIM, color=color))

    return "\n".join(lines)
