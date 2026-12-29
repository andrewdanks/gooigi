"""History event reconstruction, payload coercion, and live activity decoding."""

from __future__ import annotations

from collections.abc import Awaitable, Callable, Mapping
import contextlib
from datetime import UTC, datetime
import json
import math
from typing import Any
import uuid

from temporalio.client import WorkflowExecutionStatus, WorkflowHandle

from gooigi._formatting import (
    coerce_execution_summary,
    format_failure_traceback,
)
from gooigi.models import (
    DAGEdge,
    DAGSnapshot,
    ExecutionSummary,
    TaskNodeSnapshot,
    TaskStatus,
)
from gooigi.resources import ResourceState
from gooigi.spec import TaskSpec

DecodePayloadsFn = Callable[[Any], Awaitable[list[Any]]]

_PENDING_ACTIVITY_STATES: dict[int, str] = {
    1: "SCHEDULED",
    2: "STARTED",
    3: "CANCEL_REQUESTED",
    4: "PAUSED",
    5: "PAUSE_REQUESTED",
}

_REQUIRES_ACTIVITY_TYPES = frozenset({"requires"})
_COMPLETE_ACTIVITY_TYPES = frozenset({"is_complete"})
_RUN_ACTIVITY_TYPES = frozenset({"run"})
_RESOLVE_ACTIVITY_TYPES = frozenset({"resolve_spec"})

MAX_HISTORY_EVENTS = 10_000
HISTORY_PAGE_SIZE = 250
_DECODE_BATCH_SIZE = 200


def event_iso(ev: Any) -> str | None:
    """Extract an ISO-8601 UTC timestamp string from a Temporal history event."""
    if ev.HasField("event_time"):
        ts: datetime = ev.event_time.ToDatetime(UTC)
        return ts.isoformat()
    return None


def parse_lease_id(lease_id: str) -> tuple[str | None, str]:
    """Split ``<workflow_id>[:<run_id>]:<module.Class:hash>[#wN]`` into ``(workflow_id, task_id)``."""
    base = lease_id
    if "#w" in base:
        head, tail = base.rsplit("#w", 1)
        if tail.isdigit():
            base = head
    parts = base.rsplit(":", 3)
    if len(parts) == 4:
        wf_id, maybe_run_id, class_part, digest = parts
        try:
            uuid.UUID(maybe_run_id)
            return wf_id, f"{class_part}:{digest}"
        except ValueError:
            pass
    parts_legacy = base.rsplit(":", 2)
    if len(parts_legacy) == 3:
        wf_id, class_part, digest = parts_legacy
        return wf_id, f"{class_part}:{digest}"
    return None, base


def _detect_digest_length(*task_ids: str) -> int | None:
    """Infer SHA-256 hex digest prefix length (e.g. 12 or 16) from recorded task IDs."""
    for tid in task_ids:
        if ":" not in tid:
            continue
        digest = tid.rsplit(":", 1)[-1]
        if 1 <= len(digest) <= 64 and all(c in "0123456789abcdef" for c in digest):
            return len(digest)
    return None


def extract_failure_message(failure: Any) -> tuple[str | None, str | None]:
    """Return ``(error_type, error_message)`` from a Temporal protobuf ``Failure``."""
    if failure is None:
        return None, None
    cur = failure
    # Unwrap ActivityFailure -> ApplicationFailure cause when present
    if cur.HasField("cause") and cur.cause.message:
        cur = cur.cause
    err_type: str | None = None
    if cur.HasField("application_failure_info") and cur.application_failure_info.type:
        err_type = cur.application_failure_info.type
    msg = cur.message or failure.message or None
    if err_type and msg and not msg.startswith(f"{err_type}:"):
        return err_type, f"{err_type}: {msg}"
    return err_type, msg


def summary_to_snapshot(summary: ExecutionSummary) -> DAGSnapshot:
    """Build a fallback :class:`DAGSnapshot` when only an ``ExecutionSummary`` is available."""
    nodes: dict[str, TaskNodeSnapshot] = {}
    for tid, outcome in summary.outcomes.items():
        class_part = tid.split(":", 1)[0]
        class_name = class_part.rsplit(".", 1)[-1] if "." in class_part else class_part
        module_name = class_part.rsplit(".", 1)[0] if "." in class_part else ""
        nodes[tid] = TaskNodeSnapshot(
            task_id=tid,
            label=outcome.label or tid,
            class_name=class_name,
            module=module_name,
            status=outcome.status,
            error=outcome.error,
            started_at=outcome.started_at,
            finished_at=outcome.finished_at,
        )
    return DAGSnapshot(root_task_id=summary.root_task_id, nodes=nodes, edges=[])


def overlay_summary_onto_snapshot(
    snap: DAGSnapshot, summary: ExecutionSummary
) -> DAGSnapshot:
    """Overlay authoritative final outcomes onto a (possibly truncated) snapshot."""
    nodes = dict(snap.nodes)
    for tid, outcome in summary.outcomes.items():
        existing = nodes.get(tid)
        if existing is not None:
            nodes[tid] = TaskNodeSnapshot(
                task_id=existing.task_id,
                label=existing.label,
                class_name=existing.class_name,
                module=existing.module,
                params=dict(existing.params),
                status=outcome.status,
                error=outcome.error if outcome.error is not None else existing.error,
                error_traceback=existing.error_traceback,
                task_queue=existing.task_queue,
                resources=dict(existing.resources),
                started_at=existing.started_at or outcome.started_at,
                finished_at=existing.finished_at or outcome.finished_at,
                is_dynamic=existing.is_dynamic,
            )
        else:
            class_part = tid.split(":", 1)[0]
            class_name = (
                class_part.rsplit(".", 1)[-1] if "." in class_part else class_part
            )
            module_name = class_part.rsplit(".", 1)[0] if "." in class_part else ""
            nodes[tid] = TaskNodeSnapshot(
                task_id=tid,
                label=outcome.label or tid,
                class_name=class_name,
                module=module_name,
                status=outcome.status,
                error=outcome.error,
                started_at=outcome.started_at,
                finished_at=outcome.finished_at,
            )
    return DAGSnapshot(
        root_task_id=snap.root_task_id or summary.root_task_id,
        nodes=nodes,
        edges=list(snap.edges),
        resource_manager_id=snap.resource_manager_id,
    )


def _coerce_resources_map(raw: Any) -> dict[str, int]:
    if not isinstance(raw, Mapping):
        return {}
    out: dict[str, int] = {}
    for k, v in raw.items():
        if isinstance(v, bool):
            continue
        if isinstance(v, int):
            out[str(k)] = v
        elif isinstance(v, (float, str)):
            with contextlib.suppress(ValueError):
                out[str(k)] = int(v)
    return out


def coerce_snapshot(raw: Any) -> DAGSnapshot:
    """Ensure a query result is a `DAGSnapshot` instance."""
    if isinstance(raw, DAGSnapshot):
        return raw
    if isinstance(raw, Mapping):
        nodes: dict[str, TaskNodeSnapshot] = {}
        for tid, item in raw.get("nodes", {}).items():
            nodes[tid] = TaskNodeSnapshot(
                task_id=item["task_id"],
                label=item.get("label", tid),
                class_name=item.get("class_name", tid),
                module=item.get("module", ""),
                params=dict(item.get("params", {})),
                status=TaskStatus(item.get("status", TaskStatus.PENDING)),
                error=item.get("error"),
                error_traceback=item.get("error_traceback"),
                task_queue=item.get("task_queue", "default"),
                resources=_coerce_resources_map(item.get("resources")),
                started_at=item.get("started_at"),
                finished_at=item.get("finished_at"),
                is_dynamic=bool(item.get("is_dynamic", False)),
            )

        edges = [
            DAGEdge(
                source=edge["source"],
                target=edge["target"],
                dynamic=bool(edge.get("dynamic", False)),
            )
            for edge in raw.get("edges", [])
        ]
        return DAGSnapshot(
            root_task_id=raw.get("root_task_id", ""),
            nodes=nodes,
            edges=edges,
            resource_manager_id=raw.get("resource_manager_id"),
        )
    raise TypeError(f"Unexpected DAGSnapshot payload type: {type(raw).__name__}")


def coerce_resource_state(raw: Any) -> ResourceState:
    """Ensure a query result is a :class:`ResourceState` instance."""
    if isinstance(raw, ResourceState):
        return raw
    if isinstance(raw, Mapping):
        raw_ttl = raw.get("lease_ttl_seconds", 3600.0)
        raw_exp = raw.get("lease_expires_at")
        return ResourceState(
            capacity={k: int(v) for k, v in raw.get("capacity", {}).items()},
            leases={
                lease_id: {k: int(v) for k, v in req.items()}
                for lease_id, req in raw.get("leases", {}).items()
            },
            continue_as_new_threshold=int(raw.get("continue_as_new_threshold", 500)),
            waiters={
                lease_id: {k: int(v) for k, v in req.items()}
                for lease_id, req in raw.get("waiters", {}).items()
            },
            lease_ttl_seconds=float(raw_ttl) if raw_ttl is not None else None,
            lease_expires_at={str(k): float(v) for k, v in raw_exp.items()}
            if isinstance(raw_exp, Mapping)
            else {},
        )
    raise TypeError(f"Unexpected ResourceState payload type: {type(raw).__name__}")


async def iter_history_events_bounded(
    handle: WorkflowHandle[Any, Any], max_events: int = MAX_HISTORY_EVENTS
) -> tuple[list[Any], bool]:
    """Fetch workflow history events up to `max_events` using paged iteration."""
    events: list[Any] = []
    truncated = False
    async for ev in handle.fetch_history_events(page_size=HISTORY_PAGE_SIZE):
        if len(events) >= max_events:
            truncated = True
            break
        events.append(ev)
    return events, truncated


async def _batch_decode_event_payloads(
    events: list[Any],
    decode_payloads: DecodePayloadsFn,
) -> dict[int, list[Any]]:
    """Decode payloads across relevant history events in bounded batches.

    Avoids issuing one sequential codec/data-converter round-trip per event.
    """
    # Collect `(event_id, payload_list)` references for events we inspect.
    pending_refs: list[tuple[int, list[Any]]] = []
    for ev in events:
        ev_type = ev.WhichOneof("attributes")
        raw_payloads: Any = None
        if ev_type == "workflow_execution_started_event_attributes":
            raw_payloads = ev.workflow_execution_started_event_attributes.input.payloads
        elif ev_type == "activity_task_scheduled_event_attributes":
            raw_payloads = ev.activity_task_scheduled_event_attributes.input.payloads
        elif ev_type == "activity_task_completed_event_attributes":
            raw_payloads = ev.activity_task_completed_event_attributes.result.payloads
        elif ev_type == "workflow_execution_completed_event_attributes":
            raw_payloads = (
                ev.workflow_execution_completed_event_attributes.result.payloads
            )
        elif ev_type == "workflow_execution_failed_event_attributes":
            wf_fail_attr = ev.workflow_execution_failed_event_attributes
            if (
                wf_fail_attr.HasField("failure")
                and wf_fail_attr.failure.HasField("application_failure_info")
                and wf_fail_attr.failure.application_failure_info.type == "DAGFailed"
            ):
                raw_payloads = (
                    wf_fail_attr.failure.application_failure_info.details.payloads
                )
        if raw_payloads:
            payload_list = list(raw_payloads)
            if payload_list:
                pending_refs.append((ev.event_id, payload_list))

    decoded_by_event: dict[int, list[Any]] = {}
    if not pending_refs:
        return decoded_by_event

    # Flatten into chunks to preserve batch decoding without excessive memory.
    flat_payloads: list[Any] = []
    slices: list[tuple[int, int, int]] = []
    for ev_id, p_list in pending_refs:
        start = len(flat_payloads)
        flat_payloads.extend(p_list)
        slices.append((ev_id, start, len(flat_payloads)))

    decoded_flat: list[Any] = []
    batch_failed = False
    for offset in range(0, len(flat_payloads), _DECODE_BATCH_SIZE):
        chunk = flat_payloads[offset : offset + _DECODE_BATCH_SIZE]
        result = await decode_payloads(chunk)
        if len(result) != len(chunk):
            # Fall back to per-event decoding if one corrupt payload failed a batch.
            batch_failed = True
            break
        decoded_flat.extend(result)

    if batch_failed:
        for ev_id, p_list in pending_refs:
            decoded_by_event[ev_id] = await decode_payloads(p_list)
    else:
        for ev_id, start, end in slices:
            decoded_by_event[ev_id] = decoded_flat[start:end]

    return decoded_by_event


async def reconstruct_snapshot_from_history(
    handle: WorkflowHandle[Any, Any],
    default_task_queue: str,
    decode_payloads: DecodePayloadsFn,
    *,
    wf_status: WorkflowExecutionStatus | None = None,
) -> tuple[DAGSnapshot, bool]:
    """Reconstruct a :class:`DAGSnapshot` from bounded Temporal event history.

    Requires zero running workers. Automatically detects whether the recorded
    workflow used 12-char (pre-``task-id-16``) or 16-char task ID digests so
    overlaid ``ExecutionSummary`` outcomes never create duplicate nodes.
    """
    events, truncated = await iter_history_events_bounded(handle)
    decoded_by_event = await _batch_decode_event_payloads(events, decode_payloads)

    # First pass: infer digest length from recorded activity IDs or final summary.
    detected_len: int | None = None
    for ev in events:
        ev_type = ev.WhichOneof("attributes")
        if ev_type == "activity_task_scheduled_event_attributes":
            act_id: str = ev.activity_task_scheduled_event_attributes.activity_id
            if act_id.startswith("run:"):
                raw_tid = act_id[len("run:") :].split("#", 1)[0]
                detected_len = _detect_digest_length(raw_tid)
                if detected_len is not None:
                    break
        elif ev_type == "workflow_execution_completed_event_attributes":
            res = decoded_by_event.get(ev.event_id)
            if res:
                with contextlib.suppress(TypeError):
                    s = coerce_execution_summary(res[0])
                    detected_len = _detect_digest_length(s.root_task_id, *s.outcomes)
                    if detected_len is not None:
                        break
        elif ev_type == "workflow_execution_failed_event_attributes":
            details = decoded_by_event.get(ev.event_id)
            if details:
                with contextlib.suppress(TypeError):
                    s = coerce_execution_summary(details[0])
                    detected_len = _detect_digest_length(s.root_task_id, *s.outcomes)
                    if detected_len is not None:
                        break

    digest_length = detected_len if detected_len is not None else 16

    root_task_id = ""
    placeholder_root_spec: TaskSpec | None = None
    started_root_id: str | None = None
    first_executed_task_id: str | None = None
    has_logical_date_param = False
    resolve_root_spec_flag = False
    resource_manager_id: str | None = None
    specs: dict[str, TaskSpec] = {}
    statuses: dict[str, TaskStatus] = {}
    errors: dict[str, str | None] = {}
    error_tracebacks: dict[str, str | None] = {}
    run_queues: dict[str, str] = {}
    started_at: dict[str, str] = {}
    finished_at: dict[str, str] = {}
    edge_flags: dict[tuple[str, str], bool] = {}
    dynamic_tasks: set[str] = set()

    scheduled_requires: dict[int, str] = {}
    scheduled_complete: dict[int, str] = {}
    scheduled_run: dict[int, str] = {}
    scheduled_resolve: dict[int, TaskSpec] = {}
    executed_task_ids: set[str] = set()

    final_summary: ExecutionSummary | None = None
    closed_reason: str | None = None
    closed_at: str | None = None

    def _register_spec(spec: TaskSpec) -> str:
        tid = spec.task_id(digest_length=digest_length)
        specs.setdefault(tid, spec)
        statuses.setdefault(tid, TaskStatus.PENDING)
        return tid

    for ev in events:
        ev_type = ev.WhichOneof("attributes")
        ev_time = event_iso(ev)

        if ev_type == "workflow_execution_started_event_attributes":
            args = decoded_by_event.get(ev.event_id)
            if args and isinstance(args[0], Mapping):
                cfg = args[0]
                has_logical_date_param = bool(cfg.get("logical_date_param"))
                resolve_root_spec_flag = bool(cfg.get("resolve_root_spec"))
                root_spec = TaskSpec.from_dict(cfg.get("root"))
                if root_spec is not None:
                    placeholder_root_spec = root_spec
                    if not has_logical_date_param and not resolve_root_spec_flag:
                        root_task_id = _register_spec(root_spec)
                        started_root_id = root_task_id
                rm_val = cfg.get("resource_manager_id")
                if isinstance(rm_val, str) and rm_val:
                    resource_manager_id = rm_val

        elif ev_type == "activity_task_scheduled_event_attributes":
            sched_attr = ev.activity_task_scheduled_event_attributes
            act_type = sched_attr.activity_type.name
            act_queue = sched_attr.task_queue.name or default_task_queue
            args = decoded_by_event.get(ev.event_id)
            if not args:
                continue
            spec = TaskSpec.from_dict(args[0])
            if spec is None:
                continue
            if act_type in _RESOLVE_ACTIVITY_TYPES:
                scheduled_resolve[ev.event_id] = spec
                continue
            tid = _register_spec(spec)
            executed_task_ids.add(tid)
            if first_executed_task_id is None:
                first_executed_task_id = tid

            if act_type in _REQUIRES_ACTIVITY_TYPES:
                scheduled_requires[ev.event_id] = tid
            elif act_type in _COMPLETE_ACTIVITY_TYPES:
                scheduled_complete[ev.event_id] = tid
            elif act_type in _RUN_ACTIVITY_TYPES:
                scheduled_run[ev.event_id] = tid
                run_queues[tid] = act_queue
                statuses[tid] = TaskStatus.RUNNING

        elif ev_type == "activity_task_started_event_attributes":
            act_started_attr = ev.activity_task_started_event_attributes
            tid_opt = scheduled_run.get(act_started_attr.scheduled_event_id)
            if tid_opt is not None:
                if ev_time and tid_opt not in started_at:
                    started_at[tid_opt] = ev_time
                statuses[tid_opt] = TaskStatus.RUNNING

        elif ev_type == "activity_task_completed_event_attributes":
            comp_attr = ev.activity_task_completed_event_attributes
            sched_id = comp_attr.scheduled_event_id
            if sched_id in scheduled_resolve:
                res = decoded_by_event.get(ev.event_id)
                resolved_spec = TaskSpec.from_dict(res[0]) if res else None
                if resolved_spec is not None and not has_logical_date_param:
                    root_task_id = _register_spec(resolved_spec)
            elif sched_id in scheduled_requires:
                parent_id = scheduled_requires[sched_id]
                res = decoded_by_event.get(ev.event_id)
                if res and isinstance(res[0], list):
                    for raw_dep in res[0]:
                        dep_spec = TaskSpec.from_dict(raw_dep)
                        if dep_spec is not None:
                            dep_id = _register_spec(dep_spec)
                            edge_flags.setdefault((parent_id, dep_id), False)
            elif sched_id in scheduled_complete:
                tid = scheduled_complete[sched_id]
                res = decoded_by_event.get(ev.event_id)
                if res and res[0] is True:
                    statuses[tid] = TaskStatus.ALREADY_DONE
                    if ev_time:
                        finished_at[tid] = ev_time
            elif sched_id in scheduled_run:
                tid = scheduled_run[sched_id]
                res = decoded_by_event.get(ev.event_id)
                if res and isinstance(res[0], Mapping) and res[0].get("done") is False:
                    statuses[tid] = TaskStatus.PENDING_DYNAMIC
                    raw_deps = res[0].get("yielded_deps")
                    if isinstance(raw_deps, list):
                        for raw_dep in raw_deps:
                            dep_spec = TaskSpec.from_dict(raw_dep)
                            if dep_spec is not None:
                                dep_id = dep_spec.task_id(digest_length=digest_length)
                                if dep_id not in specs:
                                    dynamic_tasks.add(dep_id)
                                _register_spec(dep_spec)
                                edge_flags[(tid, dep_id)] = True
                else:
                    statuses[tid] = TaskStatus.SUCCEEDED
                    if ev_time:
                        finished_at[tid] = ev_time

        elif ev_type == "activity_task_failed_event_attributes":
            fail_attr = ev.activity_task_failed_event_attributes
            sched_id = fail_attr.scheduled_event_id
            if sched_id in scheduled_resolve:
                tid_opt = _register_spec(scheduled_resolve[sched_id])
                if not root_task_id:
                    root_task_id = tid_opt
            else:
                tid_opt = (
                    scheduled_run.get(sched_id)
                    or scheduled_requires.get(sched_id)
                    or scheduled_complete.get(sched_id)
                )
            if tid_opt is not None:
                _, err_msg = extract_failure_message(fail_attr.failure)
                statuses[tid_opt] = TaskStatus.FAILED
                errors[tid_opt] = err_msg
                tb = format_failure_traceback(fail_attr.failure)
                if tb:
                    error_tracebacks[tid_opt] = tb
                if ev_time:
                    finished_at[tid_opt] = ev_time

        elif ev_type == "activity_task_timed_out_event_attributes":
            to_attr = ev.activity_task_timed_out_event_attributes
            sched_id = to_attr.scheduled_event_id
            if sched_id in scheduled_resolve:
                tid_opt = _register_spec(scheduled_resolve[sched_id])
                if not root_task_id:
                    root_task_id = tid_opt
            else:
                tid_opt = (
                    scheduled_run.get(sched_id)
                    or scheduled_requires.get(sched_id)
                    or scheduled_complete.get(sched_id)
                )
            if tid_opt is not None:
                _, err_msg = extract_failure_message(to_attr.failure)
                statuses[tid_opt] = TaskStatus.FAILED
                errors[tid_opt] = err_msg or "Activity timed out"
                tb = format_failure_traceback(to_attr.failure)
                if tb:
                    error_tracebacks[tid_opt] = tb
                if ev_time:
                    finished_at[tid_opt] = ev_time

        elif ev_type == "activity_task_canceled_event_attributes":
            cancel_attr = ev.activity_task_canceled_event_attributes
            sched_id = cancel_attr.scheduled_event_id
            if sched_id in scheduled_resolve:
                tid_opt = _register_spec(scheduled_resolve[sched_id])
                if not root_task_id:
                    root_task_id = tid_opt
            else:
                tid_opt = (
                    scheduled_run.get(sched_id)
                    or scheduled_requires.get(sched_id)
                    or scheduled_complete.get(sched_id)
                )
            if tid_opt is not None and statuses.get(tid_opt) in (
                TaskStatus.PENDING,
                TaskStatus.RUNNING,
                TaskStatus.PENDING_DYNAMIC,
            ):
                statuses[tid_opt] = TaskStatus.FAILED
                errors.setdefault(tid_opt, "Activity canceled")
                if ev_time:
                    finished_at[tid_opt] = ev_time

        elif ev_type == "workflow_execution_canceled_event_attributes":
            closed_reason = "Workflow canceled"
            closed_at = ev_time

        elif ev_type == "workflow_execution_terminated_event_attributes":
            term_attr = ev.workflow_execution_terminated_event_attributes
            reason_txt = term_attr.reason.strip() if term_attr.reason else ""
            closed_reason = (
                f"Workflow terminated: {reason_txt}"
                if reason_txt
                else "Workflow terminated"
            )
            closed_at = ev_time

        elif ev_type == "workflow_execution_timed_out_event_attributes":
            closed_reason = "Workflow timed out"
            closed_at = ev_time

        elif ev_type == "workflow_execution_completed_event_attributes":
            res = decoded_by_event.get(ev.event_id)
            if res:
                with contextlib.suppress(TypeError):
                    final_summary = coerce_execution_summary(res[0])

        elif ev_type == "workflow_execution_failed_event_attributes":
            details = decoded_by_event.get(ev.event_id)
            if details:
                with contextlib.suppress(TypeError):
                    final_summary = coerce_execution_summary(details[0])

    # Overlay authoritative final outcomes (e.g. UPSTREAM_FAILED propagation)
    summary_labels: dict[str, str] = {}
    if final_summary is not None:
        if final_summary.root_task_id:
            if (
                started_root_id is not None
                and started_root_id != final_summary.root_task_id
                and started_root_id not in executed_task_ids
                and started_root_id not in final_summary.outcomes
            ):
                specs.pop(started_root_id, None)
                statuses.pop(started_root_id, None)
            root_task_id = final_summary.root_task_id
        for tid, outcome in final_summary.outcomes.items():
            statuses[tid] = outcome.status
            if outcome.error is not None:
                errors[tid] = outcome.error
            if outcome.label:
                summary_labels[tid] = outcome.label
            if outcome.started_at and tid not in started_at:
                started_at[tid] = outcome.started_at
            if outcome.finished_at and tid not in finished_at:
                finished_at[tid] = outcome.finished_at

    if not root_task_id:
        if first_executed_task_id is not None:
            root_task_id = first_executed_task_id
        elif placeholder_root_spec is not None:
            root_task_id = _register_spec(placeholder_root_spec)

    # Mark remaining in-flight tasks terminal when the workflow itself closed
    # via cancellation, termination, or timeout so snapshots never stay stuck RUNNING.
    if closed_reason is None:
        if wf_status == WorkflowExecutionStatus.CANCELED:
            closed_reason = "Workflow canceled"
        elif wf_status == WorkflowExecutionStatus.TERMINATED:
            closed_reason = "Workflow terminated"
        elif wf_status == WorkflowExecutionStatus.TIMED_OUT:
            closed_reason = "Workflow timed out"
    if closed_reason is not None:
        for tid, st in list(statuses.items()):
            if st in (TaskStatus.RUNNING, TaskStatus.PENDING_DYNAMIC):
                statuses[tid] = TaskStatus.FAILED
                if not errors.get(tid):
                    errors[tid] = closed_reason
                if closed_at and tid not in finished_at:
                    finished_at[tid] = closed_at

    all_task_ids = set(specs) | set(statuses)
    nodes: dict[str, TaskNodeSnapshot] = {}
    for tid in sorted(all_task_ids):
        spec_opt = specs.get(tid)
        status = statuses.get(tid, TaskStatus.PENDING)
        err = errors.get(tid)
        if spec_opt is not None:
            queue = run_queues.get(
                tid,
                spec_opt.config.task_queue
                if spec_opt.config.task_queue is not None
                else default_task_queue,
            )
            nodes[tid] = TaskNodeSnapshot(
                task_id=tid,
                label=spec_opt.display_name(),
                class_name=spec_opt.class_name,
                module=spec_opt.module,
                params=dict(spec_opt.params),
                status=status,
                error=err,
                error_traceback=error_tracebacks.get(tid),
                task_queue=queue,
                resources=dict(spec_opt.config.resources),
                started_at=started_at.get(tid),
                finished_at=finished_at.get(tid),
                is_dynamic=tid in dynamic_tasks,
            )
        else:
            class_part = tid.split(":", 1)[0]
            class_name = (
                class_part.rsplit(".", 1)[-1] if "." in class_part else class_part
            )
            module_name = class_part.rsplit(".", 1)[0] if "." in class_part else ""
            nodes[tid] = TaskNodeSnapshot(
                task_id=tid,
                label=summary_labels.get(tid, tid),
                class_name=class_name,
                module=module_name,
                status=status,
                error=err,
                error_traceback=error_tracebacks.get(tid),
                task_queue=run_queues.get(tid, default_task_queue),
                started_at=started_at.get(tid),
                finished_at=finished_at.get(tid),
                is_dynamic=tid in dynamic_tasks,
            )

    edges = [
        DAGEdge(source=src, target=tgt, dynamic=is_dyn)
        for (src, tgt), is_dyn in sorted(edge_flags.items())
    ]

    return (
        DAGSnapshot(
            root_task_id=root_task_id,
            nodes=nodes,
            edges=edges,
            resource_manager_id=resource_manager_id,
        ),
        truncated,
    )


async def extract_live_activities(
    raw_pending: Any,
    decode_payloads: DecodePayloadsFn,
) -> dict[str, dict[str, Any]]:
    """Decode Temporal ``pending_activities`` heartbeat payloads keyed by ``task_id``."""
    live_by_task: dict[str, dict[str, Any]] = {}
    for pa in raw_pending:
        act_id: str = pa.activity_id
        act_type: str = pa.activity_type.name
        if act_id.startswith("run:"):
            task_id = act_id[len("run:") :].split("#", 1)[0]
            phase = "running"
        elif act_id.startswith("acquire:"):
            task_id = act_id[len("acquire:") :].split("#", 1)[0]
            phase = "acquiring_resources"
        else:
            continue

        progress_percentage: float | None = None
        status_message: str | None = None
        checkpoint: Any = None
        has_checkpoint = False

        if pa.HasField("heartbeat_details") and pa.heartbeat_details.payloads:
            decoded = await decode_payloads(pa.heartbeat_details.payloads)
            if decoded and isinstance(decoded[0], Mapping):
                hb = decoded[0]
                if (
                    "progress_percentage" in hb
                    and hb["progress_percentage"] is not None
                ):
                    with contextlib.suppress(TypeError, ValueError):
                        parsed_pct = float(hb["progress_percentage"])
                        if math.isfinite(parsed_pct):
                            progress_percentage = parsed_pct
                if "status_message" in hb and hb["status_message"] is not None:
                    status_message = str(hb["status_message"])
                if "checkpoint" in hb:
                    raw_ckpt = hb["checkpoint"]
                    try:
                        json.dumps(raw_ckpt, allow_nan=False)
                        checkpoint = raw_ckpt
                    except (TypeError, ValueError):
                        checkpoint = repr(raw_ckpt)
                    has_checkpoint = True

        last_heartbeat: str | None = None
        if pa.HasField("last_heartbeat_time"):
            last_heartbeat = pa.last_heartbeat_time.ToDatetime(UTC).isoformat()

        last_started: str | None = None
        if pa.HasField("last_started_time"):
            last_started = pa.last_started_time.ToDatetime(UTC).isoformat()

        last_failure: str | None = None
        last_failure_traceback: str | None = None
        if pa.HasField("last_failure") and pa.last_failure.message:
            _, last_failure = extract_failure_message(pa.last_failure)
            last_failure_traceback = format_failure_traceback(pa.last_failure)

        live_info: dict[str, Any] = {
            "phase": phase,
            "activity_type": act_type,
            "state": _PENDING_ACTIVITY_STATES.get(int(pa.state), "UNKNOWN"),
            "attempt": int(pa.attempt),
            "maximum_attempts": int(pa.maximum_attempts),
            "progress_percentage": progress_percentage,
            "status_message": status_message,
            "has_checkpoint": has_checkpoint,
            "checkpoint": checkpoint,
            "last_heartbeat_time": last_heartbeat,
            "last_started_time": last_started,
            "last_failure": last_failure,
            "last_failure_traceback": last_failure_traceback,
            "worker_identity": pa.last_worker_identity or None,
            "waiting_for_resources": phase == "acquiring_resources",
        }
        existing = live_by_task.get(task_id)
        if existing is None:
            live_by_task[task_id] = live_info
        elif phase == "running":
            # Keep `run` as the primary live entry while preserving queue state.
            if existing.get("waiting_for_resources"):
                live_info["waiting_for_resources"] = True
            live_by_task[task_id] = live_info
        elif phase == "acquiring_resources":
            existing["waiting_for_resources"] = True

    return live_by_task
