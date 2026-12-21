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
    return f"{text[: max_chars - len(suffix)]}{suffix}"


def format_failure_traceback(failure: Any) -> str | None:
    """Format the Python stack trace chain from a Temporal protobuf ``Failure``."""
    if failure is None:
        return None
    chain: list[Any] = []
    cur = failure
    while cur is not None and (cur.message or cur.stack_trace):
        chain.append(cur)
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
    return "\n\nCaused by:\n".join(sections) if sections else None


def coerce_execution_summary(raw: Any) -> ExecutionSummary:
    """Coerce a deserialized Temporal payload into an ``ExecutionSummary``."""
    if isinstance(raw, ExecutionSummary):
        return raw
    if isinstance(raw, Mapping):
        outcomes = {
            tid: TaskOutcome(
                task_id=item["task_id"],
                status=TaskStatus(item["status"]),
                error=item.get("error"),
            )
            for tid, item in raw.get("outcomes", {}).items()
        }
        return ExecutionSummary(
            root_task_id=raw.get("root_task_id", ""),
            outcomes=outcomes,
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
        label = labels.get(tid, tid)
        err = (outcome.error or "").replace("|", "\\|").replace("\n", " ")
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
            p_label = labels.get(parent_id, parent_id)
            dep_labels = ", ".join(f"`{labels.get(d, d)}`" for d in sorted(deps))
            lines.append(f"- `{p_label}` -> {dep_labels}")
            edge_lines += 1

    return "\n".join(lines)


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
    for name, cap in sorted(capacity.items()):
        used = sum(lease.get(name, 0) for lease in leases.values())
        waiting = sum(1 for req in waiters.values() if req.get(name, 0) > 0)
        lines.append(f"| `{name}` | {used} | {cap} | {waiting} |")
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
