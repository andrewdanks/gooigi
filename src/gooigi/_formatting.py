"""Internal formatting, traceback, and summary coercion helpers.

Kept free of non-deterministic imports so Temporal Workflow code can safely
import formatting utilities without violating sandbox determinism.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from typing import Any

from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.spec import TaskSpec


def truncate_text(text: str | None, max_chars: int) -> str | None:
    """Truncate ``text`` to at most ``max_chars`` characters with an ellipsis suffix."""
    if text is None or len(text) <= max_chars:
        return text
    suffix = "… [truncated]"
    if max_chars <= len(suffix):
        return text[: max(0, max_chars)]
    return f"{text[: max_chars - len(suffix)]}{suffix}"


def bound_execution_summary(
    summary: ExecutionSummary,
    *,
    max_outcomes: int = 2_000,
    max_error_chars_total: int = 400_000,
) -> ExecutionSummary:
    """Keep an ``ExecutionSummary`` safely below Temporal's 2 MB payload limit.

    Caps total error text across outcomes to ``max_error_chars_total`` and
    caps total outcome entries to ``max_outcomes`` (preserving the root and
    failed tasks first). Normal summaries are returned untouched.
    """
    outcomes = summary.outcomes
    items = list(outcomes.items())
    if len(items) > max_outcomes:
        items.sort(
            key=lambda kv: (
                0
                if kv[0] == summary.root_task_id
                else (
                    1
                    if kv[1].status == TaskStatus.FAILED
                    else (2 if kv[1].status == TaskStatus.UPSTREAM_FAILED else 3)
                )
            )
        )
        items = items[:max_outcomes]

    num_errors = sum(1 for _, o in items if o.error)
    per_err_cap = (
        max(80, max_error_chars_total // num_errors) if num_errors > 0 else 4096
    )
    needs_error_trim = any(o.error and len(o.error) > per_err_cap for _, o in items)
    if len(outcomes) <= max_outcomes and not needs_error_trim:
        return summary

    return ExecutionSummary(
        root_task_id=summary.root_task_id,
        outcomes={
            tid: TaskOutcome(
                task_id=o.task_id,
                status=o.status,
                error=truncate_text(o.error, per_err_cap),
                label=o.label,
                started_at=o.started_at,
                finished_at=o.finished_at,
            )
            for tid, o in items
        },
        started_at=summary.started_at,
        finished_at=summary.finished_at,
    )


_MAX_FAILURE_CHAIN_DEPTH = 32


def format_failure_traceback(failure: Any) -> str | None:
    """Format the Python stack trace chain from a Temporal protobuf ``Failure``."""
    if failure is None:
        return None
    chain: list[Any] = []
    cur = failure
    depth = 0
    while cur is not None and depth < _MAX_FAILURE_CHAIN_DEPTH:
        chain.append(cur)
        depth += 1
        cur = cur.cause if cur.HasField("cause") else None
    if not any(item.stack_trace for item in chain):
        return None

    sections: list[str] = []
    for item in reversed(chain):
        err_type = (
            item.application_failure_info.type
            if item.HasField("application_failure_info")
            and item.application_failure_info.type
            else None
        )
        msg = item.message or ""
        header = (
            f"{err_type}: {msg}"
            if err_type and not msg.startswith(f"{err_type}:")
            else msg
        )
        if item.stack_trace:
            sections.append(
                f"Traceback (most recent call last):\n{item.stack_trace.rstrip()}\n{header}"
            )
        elif header:
            sections.append(header)
    return (
        "\n\nThe above exception was the direct cause of the following exception:\n\n".join(
            sections
        )
        if sections
        else None
    )


def coerce_execution_summary(raw: Any) -> ExecutionSummary:
    """Coerce a deserialized Temporal payload into an ``ExecutionSummary``."""
    if isinstance(raw, ExecutionSummary):
        return raw
    if isinstance(raw, Mapping):
        raw_outcomes = raw.get("outcomes")
        if raw_outcomes is None:
            raw_outcomes = {}
        if not isinstance(raw_outcomes, Mapping):
            raise TypeError(
                f"Unexpected ExecutionSummary outcomes type: {type(raw_outcomes).__name__}"
            )
        outcomes: dict[str, TaskOutcome] = {}
        for tid, item in raw_outcomes.items():
            if isinstance(item, TaskOutcome):
                outcomes[str(tid)] = item
                continue
            if not isinstance(item, Mapping):
                raise TypeError(
                    f"Unexpected TaskOutcome payload type for {tid!r}: {type(item).__name__}"
                )
            try:
                task_id_val = item["task_id"]
                status_val = TaskStatus(item["status"])
            except (KeyError, ValueError) as err:
                raise TypeError(
                    f"Invalid TaskOutcome payload for {tid!r}: {err}"
                ) from err
            outcomes[str(tid)] = TaskOutcome(
                task_id=str(task_id_val),
                status=status_val,
                error=item.get("error"),
                label=item.get("label"),
                started_at=item.get("started_at"),
                finished_at=item.get("finished_at"),
            )
        root_tid = raw.get("root_task_id")
        return ExecutionSummary(
            root_task_id=str(root_tid) if root_tid is not None else "",
            outcomes=outcomes,
            started_at=raw.get("started_at"),
            finished_at=raw.get("finished_at"),
        )
    raise TypeError(f"Unexpected ExecutionSummary payload type: {type(raw).__name__}")


def format_dag_static_summary(spec: TaskSpec) -> str:
    """Build the Temporal UI static summary line for a ``DAGWorkflow``."""
    return f"Gooigi DAG: {spec.display_name()}"


def format_dag_static_details(spec: TaskSpec, resource_manager_id: str | None) -> str:
    """Build the Temporal UI static Markdown details for a ``DAGWorkflow``."""
    return (
        f"**Root task:** `{spec.task_id()}`\n\n"
        f"**Resource manager:** `{resource_manager_id or 'none'}`"
    )


def _escape_md_inline(text: str) -> str:
    return (
        text.replace("`", "'").replace("|", "\\|").replace("\r", " ").replace("\n", " ")
    )


_MAX_DETAILS_CELL_ERROR_CHARS = 200
_MAX_CURRENT_DETAILS_TOTAL_CHARS = 20_000


def format_dag_current_details(
    summary: ExecutionSummary,
    outcomes: Mapping[str, TaskOutcome],
    labels: Mapping[str, str],
    edges: Mapping[str, set[str]],
    *,
    max_tasks: int = 100,
    max_edges: int = 100,
) -> str:
    """Build bounded live Markdown status + DAG edges for Temporal Web UI Current Details."""
    counts = summary.counts()
    pills = " | ".join(
        f"**{status.value}:** {count}" for status, count in counts.items() if count > 0
    )

    total_tasks = len(outcomes)
    lines = [
        f"### Gooigi DAG ({total_tasks} tasks)",
        "",
        pills or "_Initializing..._",
        "",
        "| Task | Status | Error |",
        "|---|---|---|",
    ]
    for shown, (tid, outcome) in enumerate(outcomes.items()):
        if shown >= max_tasks:
            remaining = total_tasks - shown
            lines.append(f"| _…and {remaining} more tasks_ | | |")
            break
        label = _escape_md_inline(labels.get(tid, tid))
        raw_err = truncate_text(outcome.error, _MAX_DETAILS_CELL_ERROR_CHARS) or ""
        err = _escape_md_inline(raw_err)
        lines.append(f"| `{label}` | `{outcome.status.value}` | {err} |")

    if edges:
        lines.extend(["", "### Dependencies", ""])
        edge_lines = 0
        for parent_id, deps in edges.items():
            if not deps:
                continue
            if edge_lines >= max_edges:
                lines.append(
                    "_…additional edges omitted; use Gooigi UI for full graph._"
                )
                break
            p_label = _escape_md_inline(labels.get(parent_id, parent_id))
            dep_labels = ", ".join(
                f"`{_escape_md_inline(labels.get(d, d))}`" for d in sorted(deps)
            )
            lines.append(f"- `{p_label}` -> {dep_labels}")
            edge_lines += 1

    rendered = "\n".join(lines)
    return truncate_text(rendered, _MAX_CURRENT_DETAILS_TOTAL_CHARS) or rendered


def format_resource_manager_static_summary(capacity: Mapping[str, int]) -> str:
    """Build the Temporal UI static summary line for a ``ResourceManagerWorkflow``."""
    cap_summary = ", ".join(f"{k}={v}" for k, v in sorted(capacity.items()))
    return f"Resource Manager ({cap_summary})"


def format_resource_manager_static_details(
    capacity: Mapping[str, int], continue_as_new_threshold: int
) -> str:
    """Build the Temporal UI static Markdown details for a ``ResourceManagerWorkflow``."""
    return (
        f"**Capacity:** `{dict(capacity)}`\n\n"
        f"**Continue-As-New threshold:** `{continue_as_new_threshold}` ops"
    )


def format_resource_pool_current_details(
    capacity: Mapping[str, int],
    leases: Mapping[str, Mapping[str, int]],
    waiters: Mapping[str, Mapping[str, int]],
    waiter_queue: Sequence[str],
    *,
    max_leases: int = 100,
    max_waiters: int = 100,
) -> str:
    """Build bounded live Markdown pool/lease status for ``ResourceManagerWorkflow``."""
    lines = [
        "### Resource Pool",
        "",
        "| Resource | Used | Capacity | Waiting |",
        "|---|---:|---:|---:|",
    ]
    pool_names: set[str] = set(capacity)
    for lease in leases.values():
        pool_names.update(lease)
    for req in waiters.values():
        pool_names.update(req)
    for name in sorted(pool_names):
        cap = capacity.get(name, 0)
        used = sum(lease.get(name, 0) for lease in leases.values())
        waiting = sum(1 for req in waiters.values() if req.get(name, 0) > 0)
        lines.append(f"| `{_escape_md_inline(name)}` | {used} | {cap} | {waiting} |")
    if leases:
        total_leases = len(leases)
        lines.extend(["", f"### Active Leases ({total_leases})", ""])
        for shown, (lease_id, req) in enumerate(sorted(leases.items())):
            if shown >= max_leases:
                lines.append(f"- _…and {total_leases - shown} more active leases_")
                break
            lines.append(f"- `{lease_id}`: `{req}`")
    else:
        lines.extend(["", "_No active leases._"])
    if waiters:
        queued = [(lid, waiters[lid]) for lid in waiter_queue if lid in waiters]
        if queued:
            lines.extend(["", f"### Queued Waiters ({len(queued)})", ""])
            for shown, (lease_id, waiter_req) in enumerate(queued):
                if shown >= max_waiters:
                    lines.append(f"- _…and {len(queued) - shown} more queued waiters_")
                    break
                lines.append(f"- `{lease_id}`: `{waiter_req}`")
    return "\n".join(lines)
