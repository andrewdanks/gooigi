"""Stateless Temporal inspection service backing the Gooigi Web UI.

Reads all DAG runs, task trees, live activity heartbeat progress, and global
resource manager state directly from Temporal via :class:`temporalio.client.Client`.
"""

from __future__ import annotations

import asyncio
import base64
import binascii
from collections import OrderedDict
from collections.abc import Mapping, Sequence
import contextlib
from dataclasses import MISSING, fields, is_dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import Enum
import importlib
import inspect
import json
import logging
import os
from pathlib import PurePath
import re
import sys
import time
from types import UnionType
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints
import uuid

from temporalio.client import (
    Client,
    WorkflowExecution,
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowHandle,
)
from temporalio.service import RPCError

from gooigi._formatting import (
    coerce_execution_summary as _coerce_summary,
)
from gooigi._formatting import (
    format_failure_traceback as _format_failure_traceback,
)
from gooigi.codec import (
    apply_task_config_override,
    encode_default_value,
    encode_param,
    instantiate_task_class,
    is_module_allowed,
)
from gooigi.codec import (
    parse_task_spec_str as _parse_task_spec_str,
)
from gooigi.models import (
    DAGEdge,
    DAGSnapshot,
    ExecutionSummary,
    TaskNodeSnapshot,
    TaskStatus,
)
from gooigi.resources import ResourceManagerWorkflow, ResourceState
from gooigi.spec import TaskSpec
from gooigi.task import Task, TaskConfig
from gooigi.worker import extract_summary_from_error, start_dag_workflow
from gooigi.workflow import DAGRunInput, DAGWorkflow

_STATUS_QUERY_MAP: dict[str, str] = {
    "RUNNING": "Running",
    "COMPLETED": "Completed",
    "FAILED": "Failed",
    "CANCELED": "Canceled",
    "TERMINATED": "Terminated",
    "TIMED_OUT": "TimedOut",
    "CONTINUED_AS_NEW": "ContinuedAsNew",
}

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

_DEFAULT_WF_ID_RE = re.compile(r"^gooigi-(.+)-[0-9a-f]{8}$")
_CLOSED_CACHE_MAX = 128
_UNAVAILABLE_CACHE_TTL_SECONDS = 5.0
_MAX_HISTORY_EVENTS = 10_000
_HISTORY_PAGE_SIZE = 250
_MAX_LIST_RESOURCES = 50
_MAX_CONCURRENT_RM_QUERIES = 8

_logger = logging.getLogger(__name__)
_CWD_ADDED = False


def _ensure_cwd_on_path() -> None:
    """Ensure the current working directory is on ``sys.path`` (at most once)."""
    global _CWD_ADDED
    if _CWD_ADDED:
        return
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
    _CWD_ADDED = True


def _decode_page_token(raw_token: str | None) -> bytes | None:
    if not raw_token:
        return None
    try:
        return base64.b64decode(
            raw_token.encode("ascii"), altchars=b"-_", validate=True
        )
    except (ValueError, binascii.Error) as err:
        raise ValueError("Invalid next_page_token cursor.") from err


def _encode_page_token(raw_token: bytes | None) -> str | None:
    if not raw_token:
        return None
    return base64.urlsafe_b64encode(raw_token).decode("ascii")


def _iso(dt: datetime | None) -> str | None:
    if dt is None:
        return None
    if dt.tzinfo is None:
        return dt.replace(tzinfo=UTC).isoformat()
    return dt.isoformat()


def _event_iso(ev: Any) -> str | None:
    if ev.HasField("event_time"):
        ts: datetime = ev.event_time.ToDatetime(UTC)
        return ts.isoformat()
    return None


def _status_name(status: WorkflowExecutionStatus | None) -> str:
    if status is None:
        return "UNKNOWN"
    return status.name


def _parse_lease_id(lease_id: str) -> tuple[str | None, str]:
    """Split ``<workflow_id>[:<run_id>]:<module.Class:hash>[#wN]`` into ``(workflow_id, task_id)``."""
    base = lease_id.split("#", 1)[0]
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


def _friendly_title_from_wf_id(wf_id: str) -> str:
    match = _DEFAULT_WF_ID_RE.match(wf_id)
    if match:
        return match.group(1)
    return wf_id


def _extract_task_family(display_title: str, wf_id: str) -> str:
    """Extract the Gooigi task class / family name for sidebar grouping."""
    if "(" in display_title:
        head = display_title.split("(", 1)[0].strip()
        if head:
            return head.rsplit(".", 1)[-1]
    match = _DEFAULT_WF_ID_RE.match(wf_id)
    if match:
        return match.group(1)
    return display_title or wf_id


def _parse_spec_dict(raw: Any) -> TaskSpec | None:
    """Decode a serialized ``TaskSpec`` dict (supporting both current & legacy shapes)."""
    if isinstance(raw, TaskSpec):
        return raw
    if not isinstance(raw, Mapping):
        return None
    module = raw.get("module")
    class_name = raw.get("class_name")
    if not isinstance(module, str) or not isinstance(class_name, str):
        return None

    params_raw = raw.get("params")
    params = dict(params_raw) if isinstance(params_raw, Mapping) else {}

    cfg_raw = raw.get("config")
    if isinstance(cfg_raw, Mapping):
        res_raw = cfg_raw.get("resources")
        nre_raw = cfg_raw.get("non_retryable_error_types")
        raw_tq = cfg_raw.get("task_queue")
        cfg = TaskConfig(
            task_queue=str(raw_tq) if raw_tq is not None else None,
            resources={k: int(v) for k, v in res_raw.items()}
            if isinstance(res_raw, Mapping)
            else {},
            version=str(cfg_raw["version"])
            if cfg_raw.get("version") is not None
            else None,
            max_attempts=int(cfg_raw["max_attempts"])
            if cfg_raw.get("max_attempts") is not None
            else None,
            timeout_seconds=int(cfg_raw["timeout_seconds"])
            if cfg_raw.get("timeout_seconds") is not None
            else None,
            heartbeat_timeout_seconds=int(cfg_raw["heartbeat_timeout_seconds"])
            if cfg_raw.get("heartbeat_timeout_seconds") is not None
            else None,
            retry_initial_interval_seconds=float(
                cfg_raw.get("retry_initial_interval_seconds", 1.0)
            ),
            retry_backoff_coefficient=float(
                cfg_raw.get("retry_backoff_coefficient", 2.0)
            ),
            non_retryable_error_types=[str(x) for x in nre_raw]
            if isinstance(nre_raw, list)
            else [],
            auto_heartbeat=bool(cfg_raw.get("auto_heartbeat", True)),
            verify_complete=bool(cfg_raw.get("verify_complete", True)),
        )
    else:
        res_raw = raw.get("resources")
        raw_legacy_tq = raw.get("task_queue")
        cfg = TaskConfig(
            task_queue=str(raw_legacy_tq) if raw_legacy_tq is not None else None,
            resources={k: int(v) for k, v in res_raw.items()}
            if isinstance(res_raw, Mapping)
            else {},
        )

    insig_raw = raw.get("insignificant_params")
    insignificant_params = (
        [str(x) for x in insig_raw] if isinstance(insig_raw, list) else []
    )

    return TaskSpec(
        module=module,
        class_name=class_name,
        params=params,
        config=cfg,
        insignificant_params=insignificant_params,
    )


def _extract_failure_message(failure: Any) -> tuple[str | None, str | None]:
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


def _summary_to_snapshot(summary: ExecutionSummary) -> DAGSnapshot:
    """Build a fallback :class:`DAGSnapshot` when only an ``ExecutionSummary`` is available."""
    nodes: dict[str, TaskNodeSnapshot] = {}
    for tid, outcome in summary.outcomes.items():
        class_part = tid.split(":", 1)[0]
        class_name = class_part.rsplit(".", 1)[-1] if "." in class_part else class_part
        module_name = class_part.rsplit(".", 1)[0] if "." in class_part else ""
        nodes[tid] = TaskNodeSnapshot(
            task_id=tid,
            label=tid,
            class_name=class_name,
            module=module_name,
            status=outcome.status,
            error=outcome.error,
        )
    return DAGSnapshot(root_task_id=summary.root_task_id, nodes=nodes, edges=[])


def _overlay_summary_onto_snapshot(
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
                version=existing.version,
                effective_version=existing.effective_version,
                started_at=existing.started_at,
                finished_at=existing.finished_at,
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
                label=tid,
                class_name=class_name,
                module=module_name,
                status=outcome.status,
                error=outcome.error,
            )
    return DAGSnapshot(
        root_task_id=snap.root_task_id or summary.root_task_id,
        nodes=nodes,
        edges=list(snap.edges),
        resource_manager_id=snap.resource_manager_id,
    )


def _coerce_snapshot(raw: Any) -> DAGSnapshot:
    """Ensure a query result is a :class:`DAGSnapshot` instance."""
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
                resources=dict(item.get("resources", {})),
                version=item.get("version"),
                effective_version=item.get("effective_version"),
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


def _coerce_resource_state(raw: Any) -> ResourceState:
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


class GooigiInspector:
    """Reads live and historical Gooigi state directly from Temporal."""

    def __init__(
        self, client: Client, *, allowed_modules: Sequence[str] | None = None
    ) -> None:
        self.client = client
        self.allowed_modules: tuple[str, ...] | None = (
            tuple(allowed_modules) if allowed_modules is not None else None
        )
        self._closed_cache: OrderedDict[tuple[str, str], DAGSnapshot] = OrderedDict()
        self._unavailable_cache: dict[tuple[str, str], tuple[float, str]] = {}
        _ensure_cwd_on_path()

    def _cache_get(self, key: tuple[str, str]) -> DAGSnapshot | None:
        snap = self._closed_cache.get(key)
        if snap is not None:
            self._closed_cache.move_to_end(key)
        return snap

    def _cache_put(self, key: tuple[str, str], snap: DAGSnapshot) -> None:
        self._unavailable_cache.pop(key, None)
        self._closed_cache[key] = snap
        self._closed_cache.move_to_end(key)
        while len(self._closed_cache) > _CLOSED_CACHE_MAX:
            self._closed_cache.popitem(last=False)

    def _unavailable_get(self, key: tuple[str, str]) -> str | None:
        entry = self._unavailable_cache.get(key)
        if entry is None:
            return None
        expires_at, reason = entry
        if time.monotonic() >= expires_at:
            self._unavailable_cache.pop(key, None)
            return None
        return reason

    def _unavailable_put(self, key: tuple[str, str], reason: str) -> None:
        self._unavailable_cache[key] = (
            time.monotonic() + _UNAVAILABLE_CACHE_TTL_SECONDS,
            reason,
        )
        if len(self._unavailable_cache) > _CLOSED_CACHE_MAX:
            oldest = next(iter(self._unavailable_cache))
            self._unavailable_cache.pop(oldest, None)

    async def _decode_payloads(self, payloads: Any) -> list[Any]:
        if not payloads:
            return []
        try:
            return await self.client.data_converter.decode(list(payloads))
        except Exception as err:
            _logger.warning("Failed to decode Temporal payload(s): %s", err)
            return []

    async def _extract_workflow_summary(self, wf: WorkflowExecution) -> str | None:
        """Read the root task label from workflow memo if present."""
        try:
            memo = await wf.memo()
        except Exception:
            return None
        for key in ("gooigi_root", "__temporal_static_summary"):
            val = memo.get(key)
            if isinstance(val, str) and val:
                return val
        return None

    async def check_readiness(self, *, timeout_seconds: float = 2.0) -> bool:
        """Verify live connectivity to the Temporal frontend."""
        check = getattr(self.client.service_client, "check_health", None)
        if callable(check):
            return bool(await asyncio.wait_for(check(), timeout=timeout_seconds))
        iterator = self.client.list_workflows(
            query='WorkflowType = "DAGWorkflow"', limit=1, page_size=1
        )

        async def _probe() -> bool:
            async for _ in iterator:
                break
            return True

        return await asyncio.wait_for(_probe(), timeout=timeout_seconds)

    async def list_runs_page(
        self,
        *,
        limit: int = 50,
        status: str | None = None,
        next_page_token: str | None = None,
    ) -> tuple[list[dict[str, Any]], str | None]:
        """List a single page of :class:`DAGWorkflow` executions from Temporal Visibility."""
        clauses = ['WorkflowType = "DAGWorkflow"']
        if status:
            mapped = _STATUS_QUERY_MAP.get(status.upper())
            if mapped is None:
                valid = ", ".join(sorted(_STATUS_QUERY_MAP))
                raise ValueError(f"Invalid status {status!r}. Expected one of: {valid}")
            clauses.append(f'ExecutionStatus = "{mapped}"')
        query = " AND ".join(clauses)
        token_bytes = _decode_page_token(next_page_token)

        iterator = self.client.list_workflows(
            query=query,
            limit=limit,
            page_size=limit,
            next_page_token=token_bytes,
        )
        if hasattr(iterator, "fetch_next_page"):
            await iterator.fetch_next_page(page_size=limit)
            executions = list(iterator.current_page or ())
            out_token = _encode_page_token(iterator.next_page_token)
        else:
            executions = []
            async for wf in iterator:
                executions.append(wf)
                if len(executions) >= limit:
                    break
            out_token = None

        runs: list[dict[str, Any]] = []
        for wf in executions:
            static_summary = await self._extract_workflow_summary(wf)
            display_title = static_summary or _friendly_title_from_wf_id(wf.id)
            if display_title.startswith("Gooigi DAG: "):
                display_title = display_title[len("Gooigi DAG: ") :]

            runs.append(
                {
                    "workflow_id": wf.id,
                    "run_id": wf.run_id,
                    "status": _status_name(wf.status),
                    "task_queue": wf.task_queue,
                    "start_time": _iso(wf.start_time),
                    "close_time": _iso(wf.close_time),
                    "execution_time": _iso(wf.execution_time),
                    "summary": display_title,
                    "task_family": _extract_task_family(display_title, wf.id),
                    "history_length": wf.history_length,
                }
            )
            if len(runs) >= limit:
                break

        return runs, out_token

    async def list_runs(
        self, *, limit: int = 50, status: str | None = None
    ) -> list[dict[str, Any]]:
        """List recent :class:`DAGWorkflow` executions from Temporal Visibility."""
        runs, _ = await self.list_runs_page(limit=limit, status=status)
        return runs

    async def _iter_history_events_bounded(
        self, handle: WorkflowHandle[Any, Any], max_events: int = _MAX_HISTORY_EVENTS
    ) -> tuple[list[Any], bool]:
        """Fetch workflow history events up to ``max_events`` using paged iteration."""
        events: list[Any] = []
        truncated = False
        async for ev in handle.fetch_history_events(page_size=_HISTORY_PAGE_SIZE):
            events.append(ev)
            if len(events) >= max_events:
                truncated = True
                break
        return events, truncated

    async def _reconstruct_snapshot_from_history(
        self,
        handle: WorkflowHandle[Any, Any],
        default_task_queue: str,
        *,
        wf_status: WorkflowExecutionStatus | None = None,
    ) -> tuple[DAGSnapshot, bool]:
        """Reconstruct a :class:`DAGSnapshot` from bounded Temporal event history.

        Requires zero running workers. Returns ``(snapshot, truncated)``.
        """
        events, truncated = await self._iter_history_events_bounded(handle)

        root_task_id = ""
        resource_manager_id: str | None = None
        specs: dict[str, TaskSpec] = {}
        statuses: dict[str, TaskStatus] = {}
        errors: dict[str, str | None] = {}
        error_tracebacks: dict[str, str | None] = {}
        effective_versions: dict[str, str | None] = {}
        run_queues: dict[str, str] = {}
        started_at: dict[str, str] = {}
        finished_at: dict[str, str] = {}
        edge_flags: dict[tuple[str, str], bool] = {}
        dynamic_tasks: set[str] = set()

        scheduled_requires: dict[int, str] = {}
        scheduled_complete: dict[int, str] = {}
        scheduled_run: dict[int, str] = {}

        final_summary: ExecutionSummary | None = None
        closed_reason: str | None = None
        closed_at: str | None = None

        def _register_spec(spec: TaskSpec) -> str:
            tid = spec.task_id()
            specs.setdefault(tid, spec)
            statuses.setdefault(tid, TaskStatus.PENDING)
            return tid

        for ev in events:
            ev_type = ev.WhichOneof("attributes")
            ev_time = _event_iso(ev)

            if ev_type == "workflow_execution_started_event_attributes":
                started_attr = ev.workflow_execution_started_event_attributes
                args = await self._decode_payloads(started_attr.input.payloads)
                if args and isinstance(args[0], Mapping):
                    cfg = args[0]
                    root_spec = _parse_spec_dict(cfg.get("root"))
                    if root_spec is not None:
                        root_task_id = _register_spec(root_spec)
                    rm_val = cfg.get("resource_manager_id")
                    if isinstance(rm_val, str) and rm_val:
                        resource_manager_id = rm_val

            elif ev_type == "activity_task_scheduled_event_attributes":
                sched_attr = ev.activity_task_scheduled_event_attributes
                act_type = sched_attr.activity_type.name
                act_queue = sched_attr.task_queue.name or default_task_queue
                args = await self._decode_payloads(sched_attr.input.payloads)
                if not args:
                    continue
                spec = _parse_spec_dict(args[0])
                if spec is None:
                    continue
                tid = _register_spec(spec)
                if len(args) > 1 and isinstance(args[1], str):
                    effective_versions[tid] = args[1]

                if act_type in _REQUIRES_ACTIVITY_TYPES:
                    scheduled_requires[ev.event_id] = tid
                elif act_type in _COMPLETE_ACTIVITY_TYPES:
                    scheduled_complete[ev.event_id] = tid
                elif act_type in _RUN_ACTIVITY_TYPES:
                    scheduled_run[ev.event_id] = tid
                    run_queues[tid] = act_queue
                    if ev_time and tid not in started_at:
                        started_at[tid] = ev_time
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
                if sched_id in scheduled_requires:
                    parent_id = scheduled_requires[sched_id]
                    res = await self._decode_payloads(comp_attr.result.payloads)
                    if res and isinstance(res[0], list):
                        for raw_dep in res[0]:
                            dep_spec = _parse_spec_dict(raw_dep)
                            if dep_spec is not None:
                                dep_id = _register_spec(dep_spec)
                                edge_flags.setdefault((parent_id, dep_id), False)
                elif sched_id in scheduled_complete:
                    tid = scheduled_complete[sched_id]
                    res = await self._decode_payloads(comp_attr.result.payloads)
                    if res and res[0] is True:
                        statuses[tid] = TaskStatus.ALREADY_DONE
                        if ev_time:
                            finished_at[tid] = ev_time
                elif sched_id in scheduled_run:
                    tid = scheduled_run[sched_id]
                    res = await self._decode_payloads(comp_attr.result.payloads)
                    if (
                        res
                        and isinstance(res[0], Mapping)
                        and res[0].get("done") is False
                    ):
                        statuses[tid] = TaskStatus.PENDING_DYNAMIC
                        raw_deps = res[0].get("yielded_deps")
                        if isinstance(raw_deps, list):
                            for raw_dep in raw_deps:
                                dep_spec = _parse_spec_dict(raw_dep)
                                if dep_spec is not None:
                                    dep_id = dep_spec.task_id()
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
                tid_opt = (
                    scheduled_run.get(sched_id)
                    or scheduled_requires.get(sched_id)
                    or scheduled_complete.get(sched_id)
                )
                if tid_opt is not None:
                    _, err_msg = _extract_failure_message(fail_attr.failure)
                    statuses[tid_opt] = TaskStatus.FAILED
                    errors[tid_opt] = err_msg
                    tb = _format_failure_traceback(fail_attr.failure)
                    if tb:
                        error_tracebacks[tid_opt] = tb
                    if ev_time:
                        finished_at[tid_opt] = ev_time

            elif ev_type == "activity_task_timed_out_event_attributes":
                to_attr = ev.activity_task_timed_out_event_attributes
                sched_id = to_attr.scheduled_event_id
                tid_opt = (
                    scheduled_run.get(sched_id)
                    or scheduled_requires.get(sched_id)
                    or scheduled_complete.get(sched_id)
                )
                if tid_opt is not None:
                    _, err_msg = _extract_failure_message(to_attr.failure)
                    statuses[tid_opt] = TaskStatus.FAILED
                    errors[tid_opt] = err_msg or "Activity timed out"
                    tb = _format_failure_traceback(to_attr.failure)
                    if tb:
                        error_tracebacks[tid_opt] = tb
                    if ev_time:
                        finished_at[tid_opt] = ev_time

            elif ev_type == "activity_task_canceled_event_attributes":
                cancel_attr = ev.activity_task_canceled_event_attributes
                sched_id = cancel_attr.scheduled_event_id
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
                wf_comp_attr = ev.workflow_execution_completed_event_attributes
                res = await self._decode_payloads(wf_comp_attr.result.payloads)
                if res:
                    with contextlib.suppress(TypeError):
                        final_summary = _coerce_summary(res[0])

            elif ev_type == "workflow_execution_failed_event_attributes":
                wf_fail_attr = ev.workflow_execution_failed_event_attributes
                if (
                    wf_fail_attr.HasField("failure")
                    and wf_fail_attr.failure.HasField("application_failure_info")
                    and wf_fail_attr.failure.application_failure_info.type
                    == "DAGFailed"
                ):
                    details = await self._decode_payloads(
                        wf_fail_attr.failure.application_failure_info.details.payloads
                    )
                    if details:
                        with contextlib.suppress(TypeError):
                            final_summary = _coerce_summary(details[0])

        # Overlay authoritative final outcomes (e.g. UPSTREAM_FAILED propagation)
        if final_summary is not None:
            if not root_task_id and final_summary.root_task_id:
                root_task_id = final_summary.root_task_id
            for tid, outcome in final_summary.outcomes.items():
                statuses[tid] = outcome.status
                if outcome.error is not None:
                    errors[tid] = outcome.error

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
                    version=spec_opt.config.version,
                    effective_version=effective_versions.get(tid),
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
                    label=tid,
                    class_name=class_name,
                    module=module_name,
                    status=status,
                    error=err,
                    error_traceback=error_tracebacks.get(tid),
                    task_queue=run_queues.get(tid, default_task_queue),
                    effective_version=effective_versions.get(tid),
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

    async def _extract_live_activities(
        self, raw_pending: Any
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
                decoded = await self._decode_payloads(pa.heartbeat_details.payloads)
                if decoded and isinstance(decoded[0], Mapping):
                    hb = decoded[0]
                    if (
                        "progress_percentage" in hb
                        and hb["progress_percentage"] is not None
                    ):
                        progress_percentage = float(hb["progress_percentage"])
                    if "status_message" in hb and hb["status_message"] is not None:
                        status_message = str(hb["status_message"])
                    if "checkpoint" in hb:
                        checkpoint = hb["checkpoint"]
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
                _, last_failure = _extract_failure_message(pa.last_failure)
                last_failure_traceback = _format_failure_traceback(pa.last_failure)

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

    async def _load_snapshot(
        self,
        handle: WorkflowHandle[Any, Any],
        wf_id: str,
        wf_run_id: str,
        wf_status: WorkflowExecutionStatus | None,
        task_queue: str,
    ) -> tuple[DAGSnapshot, str, str | None, bool]:
        """Load the full ``DAGSnapshot`` using the fastest reliable source.

        Returns ``(snapshot, query_source, snapshot_error, history_truncated)``.
        """
        cache_key = (wf_id, wf_run_id)
        if wf_status != WorkflowExecutionStatus.RUNNING:
            cached = self._cache_get(cache_key)
            if cached is not None:
                return cached, "history", None, False
            unavail_reason = self._unavailable_get(cache_key)
            if unavail_reason is not None:
                return (
                    DAGSnapshot(root_task_id=""),
                    "unavailable",
                    unavail_reason,
                    False,
                )

            last_err: str | None = None
            try:
                snap, truncated = await self._reconstruct_snapshot_from_history(
                    handle, task_queue, wf_status=wf_status
                )
                if snap.nodes:
                    if truncated:
                        final_summary: ExecutionSummary | None = None
                        if wf_status == WorkflowExecutionStatus.COMPLETED:
                            with contextlib.suppress(Exception):
                                final_summary = _coerce_summary(await handle.result())
                        elif wf_status == WorkflowExecutionStatus.FAILED:
                            try:
                                await handle.result()
                            except WorkflowFailureError as err:
                                final_summary = extract_summary_from_error(err)
                            except Exception:
                                pass
                        if final_summary is not None:
                            snap = _overlay_summary_onto_snapshot(snap, final_summary)
                    else:
                        self._cache_put(cache_key, snap)
                    return snap, "history", None, truncated
            except Exception as err:
                last_err = f"{type(err).__name__}: {err}"
                _logger.warning(
                    "History reconstruction failed for workflow %s: %s", wf_id, err
                )

            if wf_status == WorkflowExecutionStatus.COMPLETED:
                try:
                    raw_res = await handle.result()
                    snap = _summary_to_snapshot(_coerce_summary(raw_res))
                    self._cache_put(cache_key, snap)
                    return snap, "result", None, False
                except Exception as err:
                    last_err = f"{type(err).__name__}: {err}"
                    _logger.warning(
                        "Failed to read result for completed workflow %s: %s",
                        wf_id,
                        err,
                    )
            elif wf_status == WorkflowExecutionStatus.FAILED:
                try:
                    await handle.result()
                except WorkflowFailureError as err:
                    extracted = extract_summary_from_error(err)
                    if extracted is not None:
                        snap = _summary_to_snapshot(extracted)
                        self._cache_put(cache_key, snap)
                        return snap, "error", None, False
                    last_err = str(err.cause or err)
                except Exception as err:
                    last_err = f"{type(err).__name__}: {err}"
                    _logger.warning(
                        "Failed to read failure summary for workflow %s: %s", wf_id, err
                    )

            reason = last_err or "No DAG snapshot or event history available."
            self._unavailable_put(cache_key, reason)
            return DAGSnapshot(root_task_id=""), "unavailable", reason, False

        # Running workflow: live query first, fallback to bounded event history
        query_err: str | None = None
        try:
            raw_snap = await handle.query(
                DAGWorkflow.get_dag_snapshot,
                rpc_timeout=timedelta(seconds=2),
            )
            return _coerce_snapshot(raw_snap), "snapshot", None, False
        except Exception as err:
            query_err = f"{type(err).__name__}: {err}"
            _logger.debug(
                "Live snapshot query failed for running workflow %s (falling back to history): %s",
                wf_id,
                err,
            )

        unavail_reason = self._unavailable_get(cache_key)
        if unavail_reason is not None:
            return DAGSnapshot(root_task_id=""), "unavailable", unavail_reason, False

        try:
            snap, truncated = await self._reconstruct_snapshot_from_history(
                handle, task_queue, wf_status=wf_status
            )
            if snap.nodes:
                return snap, "history", None, truncated
        except Exception as err:
            _logger.warning(
                "History fallback failed for running workflow %s: %s", wf_id, err
            )
            query_err = f"{type(err).__name__}: {err}"

        reason = query_err or "Workflow snapshot is not yet available."
        self._unavailable_put(cache_key, reason)
        return DAGSnapshot(root_task_id=""), "unavailable", reason, False

    async def get_run_detail(
        self, workflow_id: str, run_id: str | None = None
    ) -> dict[str, Any]:
        """Return full DAG graph, live task progress, and execution summary for a workflow."""
        handle: WorkflowHandle[Any, Any] = self.client.get_workflow_handle(
            workflow_id, run_id=run_id
        )
        desc = await handle.describe()
        if desc.workflow_type != "DAGWorkflow":
            raise ValueError(
                f"Workflow {workflow_id!r} has type {desc.workflow_type!r}; "
                "expected 'DAGWorkflow'."
            )
        static_summary = await desc.static_summary()
        (
            snapshot,
            query_source,
            snapshot_error,
            history_truncated,
        ) = await self._load_snapshot(
            handle, desc.id, desc.run_id, desc.status, desc.task_queue
        )

        live_by_task = await self._extract_live_activities(
            desc.raw_description.pending_activities
        )

        summary = snapshot.to_summary()
        counts = {status.value: count for status, count in summary.counts().items()}

        serialized_nodes: dict[str, dict[str, Any]] = {}
        for tid, node in snapshot.nodes.items():
            serialized_nodes[tid] = {
                "task_id": node.task_id,
                "label": node.label,
                "class_name": node.class_name,
                "module": node.module,
                "params": node.params,
                "status": node.status.value,
                "error": node.error,
                "error_traceback": node.error_traceback,
                "task_queue": node.task_queue,
                "resources": node.resources,
                "version": node.version,
                "effective_version": node.effective_version,
                "started_at": node.started_at,
                "finished_at": node.finished_at,
                "is_dynamic": node.is_dynamic,
                "live": live_by_task.get(tid),
            }

        serialized_edges = [
            {
                "source": edge.source,
                "target": edge.target,
                "dynamic": edge.dynamic,
            }
            for edge in snapshot.edges
        ]

        title = static_summary or _friendly_title_from_wf_id(desc.id)
        if title.startswith("Gooigi DAG: "):
            title = title[len("Gooigi DAG: ") :]

        return {
            "workflow_id": desc.id,
            "run_id": desc.run_id,
            "status": _status_name(desc.status),
            "task_queue": desc.task_queue,
            "start_time": _iso(desc.start_time),
            "close_time": _iso(desc.close_time),
            "summary": title,
            "root_task_id": snapshot.root_task_id,
            "resource_manager_id": snapshot.resource_manager_id,
            "counts": counts,
            "total_tasks": len(serialized_nodes),
            "nodes": serialized_nodes,
            "edges": serialized_edges,
            "summary_ascii": summary.format_ascii() if serialized_nodes else "",
            "query_source": query_source,
            "snapshot_error": snapshot_error,
            "history_truncated": history_truncated,
        }

    async def _inspect_resource_manager(self, wf: WorkflowExecution) -> dict[str, Any]:
        handle = self.client.get_workflow_handle(wf.id, run_id=wf.run_id)
        try:
            raw_state = await handle.query(
                ResourceManagerWorkflow.get_state,
                rpc_timeout=timedelta(seconds=1.5),
            )
            state = _coerce_resource_state(raw_state)
        except Exception as err:
            return {
                "workflow_id": wf.id,
                "run_id": wf.run_id,
                "task_queue": wf.task_queue,
                "start_time": _iso(wf.start_time),
                "error": str(err),
                "pools": [],
                "leases": [],
                "waiters": [],
            }

        resource_names = sorted(
            set(state.capacity)
            | {r for req in state.leases.values() for r in req}
            | {r for req in state.waiters.values() for r in req}
        )
        pools: list[dict[str, Any]] = []
        for name in resource_names:
            cap = state.capacity.get(name, 0)
            used = sum(req.get(name, 0) for req in state.leases.values())
            waiting_units = sum(req.get(name, 0) for req in state.waiters.values())
            waiting_tasks = sum(
                1 for req in state.waiters.values() if req.get(name, 0) > 0
            )
            util = round((used / cap) * 100.0, 1) if cap > 0 else 0.0
            pools.append(
                {
                    "name": name,
                    "used": used,
                    "capacity": cap,
                    "waiting_tasks": waiting_tasks,
                    "waiting_units": waiting_units,
                    "utilization_pct": util,
                }
            )

        leases: list[dict[str, Any]] = []
        for lease_id, req in sorted(state.leases.items()):
            dag_wf_id, task_id = _parse_lease_id(lease_id)
            leases.append(
                {
                    "lease_id": lease_id,
                    "workflow_id": dag_wf_id,
                    "task_id": task_id,
                    "resources": req,
                }
            )

        waiters: list[dict[str, Any]] = []
        for lease_id, req in sorted(state.waiters.items()):
            dag_wf_id, task_id = _parse_lease_id(lease_id)
            waiters.append(
                {
                    "lease_id": lease_id,
                    "workflow_id": dag_wf_id,
                    "task_id": task_id,
                    "resources": req,
                }
            )

        return {
            "workflow_id": wf.id,
            "run_id": wf.run_id,
            "task_queue": wf.task_queue,
            "start_time": _iso(wf.start_time),
            "error": None,
            "pools": pools,
            "leases": leases,
            "waiters": waiters,
        }

    async def list_resources(self) -> list[dict[str, Any]]:
        """Discover running :class:`ResourceManagerWorkflow` instances with bounded concurrency."""
        query = (
            'WorkflowType = "ResourceManagerWorkflow" AND ExecutionStatus = "Running"'
        )
        iterator = self.client.list_workflows(
            query=query,
            limit=_MAX_LIST_RESOURCES,
            page_size=_MAX_LIST_RESOURCES,
        )
        executions: list[WorkflowExecution] = []
        async for wf in iterator:
            executions.append(wf)
            if len(executions) >= _MAX_LIST_RESOURCES:
                break
        if not executions:
            return []

        sem = asyncio.Semaphore(_MAX_CONCURRENT_RM_QUERIES)

        async def _bounded_inspect(wf: WorkflowExecution) -> dict[str, Any]:
            async with sem:
                return await self._inspect_resource_manager(wf)

        return list(await asyncio.gather(*(_bounded_inspect(wf) for wf in executions)))

    async def cancel_run(self, workflow_id: str, run_id: str | None = None) -> None:
        """Request cancellation of a running :class:`DAGWorkflow`."""
        handle = self.client.get_workflow_handle(workflow_id, run_id=run_id)
        desc = await handle.describe()
        if desc.workflow_type != "DAGWorkflow":
            raise ValueError(
                f"Refusing to cancel workflow {workflow_id!r} of type {desc.workflow_type!r}; "
                "expected 'DAGWorkflow'."
            )
        await handle.cancel()

    async def _start_dag_workflow(
        self,
        dag_input: DAGRunInput,
        *,
        task_queue: str,
        workflow_id: str | None = None,
    ) -> tuple[str, str | None]:
        handle = await start_dag_workflow(
            self.client,
            dag_input,
            task_queue=task_queue,
            workflow_id=workflow_id,
        )
        return handle.id, handle.result_run_id

    async def rerun_run(
        self,
        workflow_id: str,
        run_id: str | None = None,
        *,
        params_override: Mapping[str, Any] | None = None,
        task_queue_override: str | None = None,
        resource_manager_id_override: str | None = None,
        max_attempts_override: int | None = None,
    ) -> dict[str, Any]:
        """Re-execute a previous :class:`DAGWorkflow` using its original input.

        Gooigi's backward pruning automatically skips already-complete branches
        (``ALREADY_DONE``) and only re-runs failed or missing tasks.
        """
        handle: WorkflowHandle[Any, Any] = self.client.get_workflow_handle(
            workflow_id, run_id=run_id
        )
        desc = await handle.describe()
        if desc.workflow_type != "DAGWorkflow":
            raise ValueError(
                f"Refusing to re-run workflow {workflow_id!r} of type {desc.workflow_type!r}; "
                "expected 'DAGWorkflow'."
            )

        started_cfg: Mapping[str, Any] | None = None
        original_logical_dt: datetime | None = None
        async for ev in handle.fetch_history_events(page_size=1):
            if (
                ev.WhichOneof("attributes")
                == "workflow_execution_started_event_attributes"
            ):
                started_attr = ev.workflow_execution_started_event_attributes
                args = await self._decode_payloads(started_attr.input.payloads)
                if args and isinstance(args[0], Mapping):
                    started_cfg = args[0]
                if started_attr.HasField("search_attributes"):
                    raw_sched = started_attr.search_attributes.indexed_fields.get(
                        "TemporalScheduledStartTime"
                    )
                    if raw_sched is not None:
                        decoded_sched = await self._decode_payloads([raw_sched])
                        if decoded_sched:
                            val = decoded_sched[0]
                            if isinstance(val, datetime):
                                original_logical_dt = val
                            elif isinstance(val, str):
                                with contextlib.suppress(ValueError):
                                    original_logical_dt = datetime.fromisoformat(
                                        val.replace("Z", "+00:00")
                                    )
                if original_logical_dt is None and ev.HasField("event_time"):
                    original_logical_dt = ev.event_time.ToDatetime(UTC)
            break

        if started_cfg is None:
            raise ValueError(
                f"Could not read original DAGRunInput from workflow {workflow_id!r}."
            )

        root_spec = _parse_spec_dict(started_cfg.get("root"))
        if root_spec is None:
            raise ValueError(
                f"Workflow {workflow_id!r} does not contain a valid root TaskSpec."
            )
        if not is_module_allowed(root_spec.module, self.allowed_modules):
            raise PermissionError(
                f"Module {root_spec.module!r} is not permitted by allowed_modules."
            )

        raw_logical_param = started_cfg.get("logical_date_param")
        logical_date_param = (
            str(raw_logical_param) if isinstance(raw_logical_param, str) else None
        )
        logical_date_format = str(started_cfg.get("logical_date_format", "date"))

        effective_params = (
            dict(params_override)
            if params_override is not None
            else dict(root_spec.params)
        )
        if params_override is not None and not _is_json_safe(effective_params):
            raise ValueError("Task parameters must be JSON-serializable.")

        if (
            logical_date_param
            and (params_override is None or logical_date_param not in params_override)
            and original_logical_dt is not None
        ):
            formatted = (
                original_logical_dt.isoformat()
                if logical_date_format == "datetime"
                else original_logical_dt.date().isoformat()
            )
            effective_params[logical_date_param] = formatted

        if params_override is not None:
            _ensure_cwd_on_path()
            orig_spec = root_spec

            def _rebuild_override_spec() -> TaskSpec:
                try:
                    mod = importlib.import_module(orig_spec.module)
                    task_cls = getattr(mod, orig_spec.class_name)
                except (ImportError, AttributeError):
                    return TaskSpec(
                        module=orig_spec.module,
                        class_name=orig_spec.class_name,
                        params=effective_params,
                        config=orig_spec.config,
                        insignificant_params=list(orig_spec.insignificant_params),
                    )
                if not isinstance(task_cls, type) or not issubclass(task_cls, Task):
                    raise ValueError(
                        f"{orig_spec.module}.{orig_spec.class_name} is not a Task subclass."
                    )
                try:
                    instance = instantiate_task_class(task_cls, effective_params)
                except (TypeError, ValueError) as err:
                    raise ValueError(
                        f"Invalid parameters for {orig_spec.class_name}: {err}"
                    ) from err
                rebuilt = TaskSpec.from_task(instance)
                return TaskSpec(
                    module=rebuilt.module,
                    class_name=rebuilt.class_name,
                    params=rebuilt.params,
                    config=orig_spec.config,
                    insignificant_params=list(orig_spec.insignificant_params),
                )

            root_spec = await asyncio.to_thread(_rebuild_override_spec)
        elif effective_params != root_spec.params:
            root_spec = TaskSpec(
                module=root_spec.module,
                class_name=root_spec.class_name,
                params=effective_params,
                config=root_spec.config,
                insignificant_params=list(root_spec.insignificant_params),
            )

        rm_id = (
            resource_manager_id_override
            if resource_manager_id_override is not None
            else (
                str(started_cfg["resource_manager_id"])
                if started_cfg.get("resource_manager_id")
                else None
            )
        )
        if rm_id == "":
            rm_id = None

        max_attempts = (
            max_attempts_override
            if max_attempts_override is not None
            else int(started_cfg.get("max_attempts", 1))
        )
        if max_attempts < 1:
            raise ValueError("max_attempts must be >= 1")

        raw_lease_renew = started_cfg.get("lease_renew_interval_seconds", 1200.0)
        lease_renew_interval_seconds = (
            float(raw_lease_renew) if raw_lease_renew is not None else None
        )

        dag_input = DAGRunInput(
            root=root_spec,
            resource_manager_id=rm_id,
            fail_workflow_on_task_error=bool(
                started_cfg.get("fail_workflow_on_task_error", True)
            ),
            max_attempts=max_attempts,
            check_max_attempts=int(started_cfg.get("check_max_attempts", 3)),
            activity_timeout_seconds=int(
                started_cfg.get("activity_timeout_seconds", 3600)
            ),
            heartbeat_timeout_seconds=int(
                started_cfg.get("heartbeat_timeout_seconds", 30)
            ),
            max_dynamic_waves=int(started_cfg.get("max_dynamic_waves", 100)),
            lease_renew_interval_seconds=lease_renew_interval_seconds,
            resource_acquire_timeout_seconds=int(
                started_cfg.get("resource_acquire_timeout_seconds", 86400)
            ),
            logical_date_param=None,
            logical_date_format=logical_date_format,
        )
        target_queue = (task_queue_override or desc.task_queue or "default").strip()
        new_wf_id, new_run_id = await self._start_dag_workflow(
            dag_input,
            task_queue=target_queue,
        )
        return {
            "workflow_id": new_wf_id,
            "run_id": new_run_id,
            "summary": root_spec.display_name(),
            "task_queue": target_queue,
            "source_workflow_id": workflow_id,
        }

    async def trigger_run(
        self,
        *,
        task: str,
        params: Mapping[str, Any] | None = None,
        task_queue: str = "default",
        resource_manager_id: str | None = None,
        workflow_id: str | None = None,
        max_attempts: int = 1,
        fail_workflow_on_task_error: bool = True,
        config_override: Mapping[str, Any] | None = None,
    ) -> dict[str, Any]:
        """Start a new :class:`DAGWorkflow` from an ad-hoc ``module:Class`` spec."""
        module_name, class_name = _parse_task_spec_str(task)
        if not is_module_allowed(module_name, self.allowed_modules):
            raise PermissionError(
                f"Module {module_name!r} is not permitted by allowed_modules."
            )
        clean_params = dict(params or {})
        if not _is_json_safe(clean_params):
            raise ValueError("Task parameters must be JSON-serializable.")
        if isinstance(max_attempts, bool) or max_attempts < 1:
            raise ValueError("max_attempts must be a positive integer.")

        _ensure_cwd_on_path()

        def _load_local_spec() -> tuple[TaskSpec, bool]:
            try:
                mod = importlib.import_module(module_name)
                task_cls = getattr(mod, class_name)
            except (ImportError, AttributeError):
                cfg = apply_task_config_override(config_override)
                return (
                    TaskSpec(
                        module=module_name,
                        class_name=class_name,
                        params=clean_params,
                        config=cfg,
                    ),
                    False,
                )
            except Exception as err:
                raise ValueError(
                    f"Failed to import {module_name}:{class_name}: {type(err).__name__}: {err}"
                ) from err

            if not isinstance(task_cls, type) or not issubclass(task_cls, Task):
                raise ValueError(f"{module_name}.{class_name} is not a Task subclass.")
            try:
                instance = instantiate_task_class(task_cls, clean_params)
            except (TypeError, ValueError) as err:
                raise ValueError(f"Invalid parameters for {class_name}: {err}") from err
            local_spec = TaskSpec.from_task(instance)
            if config_override:
                local_spec = TaskSpec(
                    module=local_spec.module,
                    class_name=local_spec.class_name,
                    params=local_spec.params,
                    config=apply_task_config_override(
                        config_override, base=local_spec.config
                    ),
                    insignificant_params=local_spec.insignificant_params,
                )
            return local_spec, True

        spec, instantiated_locally = await asyncio.to_thread(_load_local_spec)

        clean_queue = (task_queue or "default").strip() or "default"
        clean_rm = (resource_manager_id or "").strip() or None
        clean_wf_id = (workflow_id or "").strip() or None

        dag_input = DAGRunInput(
            root=spec,
            resource_manager_id=clean_rm,
            fail_workflow_on_task_error=bool(fail_workflow_on_task_error),
            max_attempts=int(max_attempts),
            resolve_root_spec=not instantiated_locally,
            root_config_override=(
                dict(config_override)
                if not instantiated_locally and config_override
                else None
            ),
        )
        new_wf_id, new_run_id = await self._start_dag_workflow(
            dag_input,
            task_queue=clean_queue,
            workflow_id=clean_wf_id,
        )
        return {
            "workflow_id": new_wf_id,
            "run_id": new_run_id,
            "summary": spec.display_name(),
            "task_queue": clean_queue,
            "instantiated_locally": instantiated_locally,
        }

    async def update_resource_capacity(
        self, workflow_id: str, capacity: Mapping[str, int]
    ) -> None:
        """Update logical resource capacities on a running :class:`ResourceManagerWorkflow`."""
        clean: dict[str, int] = {}
        for name, limit in capacity.items():
            if not name or not isinstance(name, str):
                raise ValueError("Resource name must be a non-empty string")
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise ValueError(
                    f"Resource capacity for {name!r} must be a non-negative integer, got {limit!r}"
                )
            clean[name] = limit
        handle = self.client.get_workflow_handle(workflow_id)
        desc = await handle.describe()
        if desc.workflow_type != "ResourceManagerWorkflow":
            raise ValueError(
                f"Refusing to update capacity on workflow {workflow_id!r} of type "
                f"{desc.workflow_type!r}; expected 'ResourceManagerWorkflow'."
            )
        await handle.signal(ResourceManagerWorkflow.set_capacity, clean)


def _classify_type(annotation: Any) -> tuple[str, str, bool, list[Any] | None]:
    """Return ``(input_kind, type_label, nullable, choices)`` for a type annotation."""
    if annotation is inspect.Parameter.empty or annotation is None:
        return "str", "Any", False, None

    if isinstance(annotation, str):
        norm = annotation.strip()
        nullable = "None" in norm
        base = norm.replace("| None", "").replace("None |", "").strip()
        if base == "bool":
            return "bool", norm, nullable, None
        if base == "int":
            return "int", norm, nullable, None
        if base == "float":
            return "float", norm, nullable, None
        if base == "str":
            return "str", norm, nullable, None
        if base in ("date", "datetime.date"):
            return "date", norm, nullable, None
        if base in ("datetime", "datetime.datetime"):
            return "datetime", norm, nullable, None
        if base in ("timedelta", "datetime.timedelta"):
            return "timedelta", norm, nullable, None
        if base in (
            "Path",
            "PurePath",
            "UUID",
            "uuid.UUID",
            "Decimal",
            "decimal.Decimal",
        ):
            return "str", norm, nullable, None
        return "json", norm, nullable, None

    origin = get_origin(annotation)
    if origin is Literal:
        lit_args = get_args(annotation)
        nullable = any(a is None for a in lit_args)
        lit_choices = [encode_param(a) for a in lit_args if a is not None]
        label = f"Literal[{', '.join(repr(a) for a in lit_args)}]"
        return "enum", label, nullable, lit_choices
    if origin in (Union, UnionType):
        union_args = [a for a in get_args(annotation) if a is not type(None)]
        nullable = len(union_args) < len(get_args(annotation))
        if len(union_args) == 1:
            kind, inner_label, _, inner_choices = _classify_type(union_args[0])
            label = f"{inner_label} | None" if nullable else inner_label
            return kind, label, nullable, inner_choices
        return "json", str(annotation), nullable, None

    if annotation is bool:
        return "bool", "bool", False, None
    if annotation is int:
        return "int", "int", False, None
    if annotation is float:
        return "float", "float", False, None
    if annotation is str:
        return "str", "str", False, None
    if annotation is datetime:
        return "datetime", "datetime", False, None
    if annotation is date:
        return "date", "date", False, None
    if annotation is timedelta:
        return "timedelta", "timedelta", False, None
    if annotation is uuid.UUID:
        return "str", "UUID", False, None
    if annotation is Decimal:
        return "str", "Decimal", False, None
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        choices = [encode_param(member.value) for member in annotation]
        return "enum", annotation.__name__, False, choices
    if isinstance(annotation, type) and issubclass(annotation, PurePath):
        return "str", annotation.__name__, False, None

    type_name = getattr(annotation, "__name__", None) or str(annotation)
    return "json", type_name, False, None


def _is_json_safe(value: Any) -> bool:
    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return False
    return True


def _extract_default_task_config(task_cls: type[Task]) -> dict[str, Any]:
    cfg: TaskConfig | None = None
    cls_obj: Any = task_cls
    if is_dataclass(cls_obj):
        for f in fields(cls_obj):
            if f.name == "config":
                if f.default is not MISSING and isinstance(f.default, TaskConfig):
                    cfg = f.default
                elif f.default_factory is not MISSING:
                    try:
                        candidate = f.default_factory()
                        if isinstance(candidate, TaskConfig):
                            cfg = candidate
                    except Exception:
                        pass
                break
    if cfg is None:
        raw_cfg = getattr(task_cls, "config", None)
        if isinstance(raw_cfg, TaskConfig):
            cfg = raw_cfg
    if cfg is None:
        cfg = TaskConfig()
    return {
        "task_queue": cfg.task_queue,
        "resources": dict(cfg.resources),
        "version": cfg.version,
        "max_attempts": cfg.max_attempts,
        "timeout_seconds": cfg.timeout_seconds,
        "heartbeat_timeout_seconds": cfg.heartbeat_timeout_seconds,
    }


def inspect_task_spec(
    spec_str: str, *, allowed_modules: Sequence[str] | None = None
) -> dict[str, Any]:
    """Introspect a ``module.path:ClassName`` task to extract dataclass/init fields.

    If the module cannot be imported in the UI server environment (e.g. tasks
    only live on remote workers), returns ``importable=False`` cleanly so the UI
    can fall back to manual JSON parameter entry.
    """
    module_name, class_name = _parse_task_spec_str(spec_str)
    if not is_module_allowed(module_name, allowed_modules):
        raise PermissionError(
            f"Module {module_name!r} is not permitted by allowed_modules."
        )
    _ensure_cwd_on_path()

    try:
        mod = importlib.import_module(module_name)
        task_cls = getattr(mod, class_name)
    except (ImportError, AttributeError) as err:
        return {
            "spec": f"{module_name}:{class_name}",
            "module": module_name,
            "class_name": class_name,
            "importable": False,
            "reason": type(err).__name__,
            "doc": None,
            "fields": [],
            "default_config": None,
        }
    except Exception as err:
        _logger.warning("Error importing task %s:%s: %s", module_name, class_name, err)
        return {
            "spec": f"{module_name}:{class_name}",
            "module": module_name,
            "class_name": class_name,
            "importable": False,
            "reason": f"{type(err).__name__} during module import",
            "doc": None,
            "fields": [],
            "default_config": None,
        }

    if not isinstance(task_cls, type) or not issubclass(task_cls, Task):
        raise ValueError(f"{module_name}.{class_name} is not a Task subclass.")

    try:
        type_hints = get_type_hints(task_cls)
    except Exception:
        type_hints = {}

    extracted_fields: list[dict[str, Any]] = []
    cls_obj: Any = task_cls

    def _append_field(
        name: str,
        ann: Any,
        *,
        required: bool,
        has_default: bool,
        default_val: Any,
    ) -> None:
        input_kind, type_label, nullable, choices = _classify_type(ann)
        entry: dict[str, Any] = {
            "name": name,
            "input_type": input_kind,
            "type_label": type_label,
            "nullable": nullable,
            "required": required,
            "has_default": has_default,
            "default": default_val,
        }
        if choices is not None:
            entry["choices"] = choices
        extracted_fields.append(entry)

    if is_dataclass(cls_obj):
        for f in fields(cls_obj):
            if f.name == "config" or not f.init:
                continue
            ann = type_hints.get(f.name, f.type)
            has_default = False
            default_val: Any = None
            has_declared_default = (
                f.default is not MISSING or f.default_factory is not MISSING
            )
            if f.default is not MISSING:
                has_default, default_val = encode_default_value(f.default)
            elif f.default_factory is not MISSING:
                with contextlib.suppress(Exception):
                    has_default, default_val = encode_default_value(f.default_factory())
            _append_field(
                f.name,
                ann,
                required=not has_declared_default,
                has_default=has_default,
                default_val=default_val,
            )
    else:
        init_hints: dict[str, Any] = {}
        try:
            init_hints = get_type_hints(task_cls.__init__)
        except Exception:
            init_hints = {}
        sig = inspect.signature(task_cls.__init__)
        for param_name, param in sig.parameters.items():
            if param_name in ("self", "config"):
                continue
            if param.kind in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            ):
                continue
            ann = init_hints.get(param_name, param.annotation)
            has_default, default_val = encode_default_value(param.default)
            _append_field(
                param_name,
                ann,
                required=param.default is inspect.Parameter.empty,
                has_default=has_default,
                default_val=default_val,
            )

    doc = inspect.getdoc(task_cls)
    return {
        "spec": f"{module_name}:{class_name}",
        "module": module_name,
        "class_name": class_name,
        "importable": True,
        "reason": None,
        "doc": doc,
        "fields": extracted_fields,
        "default_config": _extract_default_task_config(task_cls),
    }


def is_not_found_error(err: Exception) -> bool:
    """Return ``True`` if ``err`` is a Temporal gRPC NOT_FOUND error."""
    return isinstance(err, RPCError) and err.status.name == "NOT_FOUND"
