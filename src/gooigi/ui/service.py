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
from datetime import UTC, datetime, timedelta
import importlib
import json
import logging
import re
import time
from typing import Any

from temporalio.client import (
    Client,
    ScheduleActionStartWorkflow,
    WorkflowExecution,
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowHandle,
)
from temporalio.service import RPCError

from gooigi._formatting import coerce_execution_summary as _coerce_summary
from gooigi.backfill import BackfillStatus, BackfillWorkflow
from gooigi.codec import (
    apply_task_config_override,
    instantiate_task_class,
    is_module_allowed,
)
from gooigi.codec import parse_task_spec_str as _parse_task_spec_str
from gooigi.models import DAGSnapshot, ExecutionSummary
from gooigi.resources import ResourceManagerWorkflow
from gooigi.spec import TaskSpec
from gooigi.task import Task
from gooigi.ui.history import (
    coerce_resource_state as _coerce_resource_state,
)
from gooigi.ui.history import (
    coerce_snapshot as _coerce_snapshot,
)
from gooigi.ui.history import (
    extract_live_activities as _extract_live_activities,
)
from gooigi.ui.history import (
    overlay_summary_onto_snapshot as _overlay_summary_onto_snapshot,
)
from gooigi.ui.history import (
    parse_lease_id as _parse_lease_id,
)
from gooigi.ui.history import (
    reconstruct_snapshot_from_history as _reconstruct_snapshot_from_history,
)
from gooigi.ui.history import (
    summary_to_snapshot as _summary_to_snapshot,
)
from gooigi.ui.introspect import (
    ensure_cwd_on_path as _ensure_cwd_on_path,
)
from gooigi.ui.introspect import (
    inspect_task_spec,
)
from gooigi.worker import extract_summary_from_error, start_dag_workflow
from gooigi.workflow import DAGRunInput, DAGWorkflow

WORKFLOW_STATUS_QUERY_MAP: dict[str, str] = {
    "RUNNING": "Running",
    "COMPLETED": "Completed",
    "FAILED": "Failed",
    "CANCELED": "Canceled",
    "TERMINATED": "Terminated",
    "TIMED_OUT": "TimedOut",
    "CONTINUED_AS_NEW": "ContinuedAsNew",
}
_STATUS_QUERY_MAP = WORKFLOW_STATUS_QUERY_MAP

_DEFAULT_WF_ID_RE = re.compile(r"^gooigi-(.+)-[0-9a-f]{8}$")
_CLOSED_CACHE_MAX = 128
_UNAVAILABLE_CACHE_TTL_SECONDS = 5.0
_RUNNING_HISTORY_CACHE_TTL_SECONDS = 2.0
_MAX_LIST_RESOURCES = 50
_MAX_LIST_SCHEDULES_DEFAULT = 100
_MAX_CONCURRENT_RM_QUERIES = 8
_MAX_CONCURRENT_MEMO_DECODES = 16

_logger = logging.getLogger(__name__)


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


def _status_name(status: WorkflowExecutionStatus | None) -> str:
    if status is None:
        return "UNKNOWN"
    return status.name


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


def _is_json_safe(value: Any) -> bool:
    try:
        json.dumps(value)
    except (TypeError, ValueError):
        return False
    return True


class GooigiInspector:
    """Reads live and historical Gooigi state directly from Temporal."""

    def __init__(
        self,
        client: Client,
        *,
        allowed_modules: Sequence[str] | None = None,
        allow_cwd_import: bool = True,
    ) -> None:
        self.client = client
        self.allowed_modules: tuple[str, ...] | None = (
            tuple(allowed_modules) if allowed_modules is not None else None
        )
        self._allow_cwd_import = allow_cwd_import
        self._closed_cache: OrderedDict[tuple[str, str], tuple[DAGSnapshot, bool]] = (
            OrderedDict()
        )
        self._running_history_cache: dict[
            tuple[str, str], tuple[float, DAGSnapshot, bool]
        ] = {}
        self._in_flight_history: dict[
            tuple[str, str], asyncio.Task[tuple[DAGSnapshot, bool]]
        ] = {}
        self._unavailable_cache: dict[tuple[str, str], tuple[float, str]] = {}
        if allow_cwd_import:
            _ensure_cwd_on_path()

    def _cache_get(self, key: tuple[str, str]) -> tuple[DAGSnapshot, bool] | None:
        entry = self._closed_cache.get(key)
        if entry is not None:
            self._closed_cache.move_to_end(key)
        return entry

    def _cache_put(
        self, key: tuple[str, str], snap: DAGSnapshot, *, truncated: bool = False
    ) -> None:
        self._unavailable_cache.pop(key, None)
        self._closed_cache[key] = (snap, truncated)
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

        executions = executions[:limit]
        if not executions:
            return [], out_token

        sem = asyncio.Semaphore(_MAX_CONCURRENT_MEMO_DECODES)

        async def _bounded_summary(wf: WorkflowExecution) -> str | None:
            async with sem:
                return await self._extract_workflow_summary(wf)

        summaries = await asyncio.gather(*(_bounded_summary(wf) for wf in executions))

        runs: list[dict[str, Any]] = []
        for wf, static_summary in zip(executions, summaries, strict=True):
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

        return runs, out_token

    async def list_runs(
        self, *, limit: int = 50, status: str | None = None
    ) -> list[dict[str, Any]]:
        """List recent :class:`DAGWorkflow` executions from Temporal Visibility."""
        runs, _ = await self.list_runs_page(limit=limit, status=status)
        return runs

    async def _reconstruct_snapshot_from_history(
        self,
        handle: WorkflowHandle[Any, Any],
        default_task_queue: str,
        *,
        wf_status: WorkflowExecutionStatus | None = None,
    ) -> tuple[DAGSnapshot, bool]:
        return await _reconstruct_snapshot_from_history(
            handle,
            default_task_queue,
            self._decode_payloads,
            wf_status=wf_status,
        )

    async def _reconstruct_snapshot_singleflight(
        self,
        cache_key: tuple[str, str],
        handle: WorkflowHandle[Any, Any],
        default_task_queue: str,
        *,
        wf_status: WorkflowExecutionStatus | None = None,
    ) -> tuple[DAGSnapshot, bool]:
        existing = self._in_flight_history.get(cache_key)
        if existing is not None:
            return await existing
        task = asyncio.create_task(
            self._reconstruct_snapshot_from_history(
                handle, default_task_queue, wf_status=wf_status
            )
        )
        self._in_flight_history[cache_key] = task
        try:
            return await task
        finally:
            if self._in_flight_history.get(cache_key) is task:
                self._in_flight_history.pop(cache_key, None)

    async def _load_snapshot(
        self,
        handle: WorkflowHandle[Any, Any],
        wf_id: str,
        wf_run_id: str,
        wf_status: WorkflowExecutionStatus | None,
        task_queue: str,
    ) -> tuple[DAGSnapshot, str, str | None, bool]:
        """Load the full `DAGSnapshot` using the fastest reliable source."""
        cache_key = (wf_id, wf_run_id)
        is_closed = (
            wf_status is not None and wf_status != WorkflowExecutionStatus.RUNNING
        )
        if is_closed:
            cached = self._cache_get(cache_key)
            if cached is not None:
                cached_snap, cached_truncated = cached
                return cached_snap, "history", None, cached_truncated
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
                snap, truncated = await self._reconstruct_snapshot_singleflight(
                    cache_key, handle, task_queue, wf_status=wf_status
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
                    self._cache_put(cache_key, snap, truncated=truncated)
                    return snap, "history", None, truncated
            except Exception as err:
                last_err = f"History reconstruction failed ({type(err).__name__})."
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
                    last_err = f"Failed to read workflow result ({type(err).__name__})."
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
                    last_err = f"Failed to read failure summary ({type(err).__name__})."
                    _logger.warning(
                        "Failed to read failure summary for workflow %s: %s", wf_id, err
                    )

            reason = last_err or "No DAG snapshot or event history available."
            self._unavailable_put(cache_key, reason)
            return DAGSnapshot(root_task_id=""), "unavailable", reason, False

        # Running (or unspecified status) workflow: live query first, fallback to bounded event history
        query_err: str | None = None
        try:
            raw_snap = await handle.query(
                DAGWorkflow.get_dag_snapshot,
                rpc_timeout=timedelta(seconds=2),
            )
            return _coerce_snapshot(raw_snap), "snapshot", None, False
        except Exception as err:
            query_err = f"Live query failed ({type(err).__name__})."
            _logger.debug(
                "Live snapshot query failed for running workflow %s (falling back to history): %s",
                wf_id,
                err,
            )

        cached_running = self._running_history_cache.get(cache_key)
        if cached_running is not None:
            expires_at, cached_snap, cached_truncated = cached_running
            if time.monotonic() < expires_at:
                return cached_snap, "history", None, cached_truncated
            self._running_history_cache.pop(cache_key, None)

        unavail_reason = self._unavailable_get(cache_key)
        if unavail_reason is not None:
            return DAGSnapshot(root_task_id=""), "unavailable", unavail_reason, False

        try:
            snap, truncated = await self._reconstruct_snapshot_singleflight(
                cache_key, handle, task_queue, wf_status=wf_status
            )
            if snap.nodes:
                self._running_history_cache[cache_key] = (
                    time.monotonic() + _RUNNING_HISTORY_CACHE_TTL_SECONDS,
                    snap,
                    truncated,
                )
                if len(self._running_history_cache) > _CLOSED_CACHE_MAX:
                    oldest_rk = next(iter(self._running_history_cache))
                    self._running_history_cache.pop(oldest_rk, None)
                return snap, "history", None, truncated
        except Exception as err:
            _logger.warning(
                "History fallback failed for running workflow %s: %s", wf_id, err
            )
            query_err = f"History fallback failed ({type(err).__name__})."

        reason = query_err or "Workflow snapshot is not yet available."
        self._unavailable_put(cache_key, reason)
        return DAGSnapshot(root_task_id=""), "unavailable", reason, False

    async def get_run_detail(
        self,
        workflow_id: str,
        run_id: str | None = None,
        *,
        verbose: bool = False,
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

        live_by_task = await _extract_live_activities(
            desc.raw_description.pending_activities, self._decode_payloads
        )

        summary = snapshot.to_summary(
            started_at=_iso(desc.start_time),
            finished_at=_iso(desc.close_time),
        )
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
            "summary_text": summary.format(verbose=verbose) if serialized_nodes else "",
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
            _logger.warning("Failed to query resource manager %s: %s", wf.id, err)
            return {
                "workflow_id": wf.id,
                "run_id": wf.run_id,
                "task_queue": wf.task_queue,
                "start_time": _iso(wf.start_time),
                "error": f"Failed to query resource manager ({type(err).__name__}).",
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
        force_override: bool | None = None,
        force_upstream_override: bool | None = None,
    ) -> dict[str, Any]:
        """Re-execute a previous :class:`DAGWorkflow` using its original input."""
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

        root_spec = TaskSpec.from_dict(started_cfg.get("root"))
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
            if self._allow_cwd_import:
                _ensure_cwd_on_path()
            orig_spec = root_spec

            def _rebuild_override_spec() -> tuple[TaskSpec, bool]:
                try:
                    mod = importlib.import_module(orig_spec.module)
                    task_cls = getattr(mod, orig_spec.class_name)
                except (ImportError, AttributeError):
                    return (
                        TaskSpec(
                            module=orig_spec.module,
                            class_name=orig_spec.class_name,
                            params=effective_params,
                            config=orig_spec.config,
                            insignificant_params=list(orig_spec.insignificant_params),
                            is_external=orig_spec.is_external,
                            has_on_timeout=orig_spec.has_on_timeout,
                        ),
                        True,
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
                return (
                    TaskSpec(
                        module=rebuilt.module,
                        class_name=rebuilt.class_name,
                        params=rebuilt.params,
                        config=orig_spec.config,
                        insignificant_params=list(orig_spec.insignificant_params),
                        is_external=rebuilt.is_external,
                        has_on_timeout=rebuilt.has_on_timeout,
                    ),
                    False,
                )

            resolved_root_spec, needs_remote_resolve = await asyncio.to_thread(
                _rebuild_override_spec
            )
        else:
            needs_remote_resolve = False
            if effective_params != root_spec.params:
                resolved_root_spec = TaskSpec(
                    module=root_spec.module,
                    class_name=root_spec.class_name,
                    params=effective_params,
                    config=root_spec.config,
                    insignificant_params=list(root_spec.insignificant_params),
                    is_external=root_spec.is_external,
                    has_on_timeout=root_spec.has_on_timeout,
                )
            else:
                resolved_root_spec = root_spec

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
        resolve_root_spec = bool(started_cfg.get("resolve_root_spec", False))
        raw_root_cfg_override = started_cfg.get("root_config_override")
        root_config_override = (
            dict(raw_root_cfg_override)
            if isinstance(raw_root_cfg_override, Mapping)
            else None
        )

        effective_force = (
            bool(force_override)
            if force_override is not None
            else bool(started_cfg.get("force", False))
        )
        effective_force_upstream = (
            bool(force_upstream_override)
            if force_upstream_override is not None
            else bool(started_cfg.get("force_upstream", False))
        )

        raw_max_conc = started_cfg.get("max_concurrent_tasks", 256)
        max_concurrent_tasks = int(raw_max_conc) if raw_max_conc is not None else None

        dag_input = DAGRunInput(
            root=resolved_root_spec,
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
            resolve_root_spec=resolve_root_spec or needs_remote_resolve,
            root_config_override=root_config_override,
            force=effective_force,
            force_upstream=effective_force_upstream,
            max_concurrent_tasks=max_concurrent_tasks,
        )
        target_queue = (
            (task_queue_override or "").strip() or desc.task_queue or "default"
        )
        new_wf_id, new_run_id = await self._start_dag_workflow(
            dag_input,
            task_queue=target_queue,
        )
        return {
            "workflow_id": new_wf_id,
            "run_id": new_run_id,
            "summary": resolved_root_spec.display_name(),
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
        force: bool = False,
        force_upstream: bool = False,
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

        if self._allow_cwd_import:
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
                _logger.warning(
                    "Error importing %s:%s during trigger_run: %s",
                    module_name,
                    class_name,
                    err,
                )
                raise ValueError(
                    f"Failed to import {module_name}:{class_name}: {type(err).__name__}"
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
                    is_external=local_spec.is_external,
                    has_on_timeout=local_spec.has_on_timeout,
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
            force=bool(force),
            force_upstream=bool(force_upstream),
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
        self,
        workflow_id: str,
        capacity: Mapping[str, int],
        *,
        remove: Sequence[str] | None = None,
    ) -> None:
        """Update or remove logical resource pools on a running :class:`ResourceManagerWorkflow`."""
        clean: dict[str, int] = {}
        for name, limit in capacity.items():
            if not name or not isinstance(name, str):
                raise ValueError("Resource name must be a non-empty string")
            if isinstance(limit, bool) or not isinstance(limit, int) or limit < 0:
                raise ValueError(
                    f"Resource capacity for {name!r} must be a non-negative integer, got {limit!r}"
                )
            clean[name] = limit
        clean_remove: list[str] = []
        if remove:
            for name in remove:
                if not name or not isinstance(name, str):
                    raise ValueError(
                        "Resource name to remove must be a non-empty string"
                    )
                if name not in clean:
                    clean_remove.append(name)

        handle = self.client.get_workflow_handle(workflow_id)
        desc = await handle.describe()
        if desc.workflow_type != "ResourceManagerWorkflow":
            raise ValueError(
                f"Refusing to update capacity on workflow {workflow_id!r} of type "
                f"{desc.workflow_type!r}; expected 'ResourceManagerWorkflow'."
            )
        if clean:
            await handle.signal(ResourceManagerWorkflow.set_capacity, clean)
        if clean_remove:
            await handle.signal(ResourceManagerWorkflow.remove_capacity, clean_remove)

    async def _load_backfill_status(
        self,
        handle: WorkflowHandle[Any, Any],
        status: WorkflowExecutionStatus | None,
    ) -> BackfillStatus | None:
        raw: Any = None
        status_name = _status_name(status)
        if status_name == "RUNNING":
            with contextlib.suppress(Exception):
                raw = await handle.query(
                    BackfillWorkflow.get_status,
                    rpc_timeout=timedelta(seconds=2),
                )
        elif status_name == "COMPLETED":
            with contextlib.suppress(Exception):
                raw = await handle.result()
        if raw is None:
            return None
        if isinstance(raw, BackfillStatus):
            return raw
        if isinstance(raw, Mapping):
            raw_results = raw.get("results", {})
            coerced_results: dict[str, ExecutionSummary] = {}
            if isinstance(raw_results, Mapping):
                for tid, item in raw_results.items():
                    with contextlib.suppress(TypeError):
                        coerced_results[str(tid)] = _coerce_summary(item)
            return BackfillStatus(
                total=int(raw.get("total", 0)),
                completed=int(raw.get("completed", 0)),
                succeeded=int(raw.get("succeeded", 0)),
                failed=int(raw.get("failed", 0)),
                running=int(raw.get("running", 0)),
                pending=int(raw.get("pending", 0)),
                results=coerced_results,
                failed_task_ids=[str(x) for x in raw.get("failed_task_ids", []) or ()],
            )
        return None

    async def list_backfills(
        self, *, limit: int = 50, status: str | None = None
    ) -> list[dict[str, Any]]:
        """List recent :class:`BackfillWorkflow` executions with live/final progress."""
        clauses = ['WorkflowType = "BackfillWorkflow"']
        if status:
            mapped = WORKFLOW_STATUS_QUERY_MAP.get(status.upper())
            if mapped is None:
                valid = ", ".join(sorted(WORKFLOW_STATUS_QUERY_MAP))
                raise ValueError(f"Invalid status {status!r}. Expected one of: {valid}")
            clauses.append(f'ExecutionStatus = "{mapped}"')
        query = " AND ".join(clauses)
        executions: list[WorkflowExecution] = []
        iterator = self.client.list_workflows(query=query, limit=limit, page_size=limit)
        async for wf in iterator:
            executions.append(wf)
            if len(executions) >= limit:
                break
        if not executions:
            return []

        sem = asyncio.Semaphore(_MAX_CONCURRENT_RM_QUERIES)

        async def _inspect(wf: WorkflowExecution) -> dict[str, Any]:
            async with sem:
                handle = self.client.get_workflow_handle(wf.id, run_id=wf.run_id)
                bf_status = await self._load_backfill_status(handle, wf.status)
                summary = await self._extract_workflow_summary(wf)
                return {
                    "workflow_id": wf.id,
                    "run_id": wf.run_id,
                    "status": _status_name(wf.status),
                    "task_queue": wf.task_queue,
                    "start_time": _iso(wf.start_time),
                    "close_time": _iso(wf.close_time),
                    "summary": summary or wf.id,
                    "total": bf_status.total if bf_status else None,
                    "completed": bf_status.completed if bf_status else None,
                    "succeeded": bf_status.succeeded if bf_status else None,
                    "failed": bf_status.failed if bf_status else None,
                    "running": bf_status.running if bf_status else None,
                    "pending": bf_status.pending if bf_status else None,
                    "failed_task_ids": list(bf_status.failed_task_ids)
                    if bf_status
                    else [],
                }

        return list(await asyncio.gather(*(_inspect(wf) for wf in executions)))

    async def get_backfill_detail(
        self, workflow_id: str, run_id: str | None = None
    ) -> dict[str, Any]:
        """Return detailed progress and per-partition outcomes for a BackfillWorkflow."""
        handle = self.client.get_workflow_handle(workflow_id, run_id=run_id)
        desc = await handle.describe()
        if desc.workflow_type != "BackfillWorkflow":
            raise ValueError(
                f"Workflow {workflow_id!r} has type {desc.workflow_type!r}; "
                "expected 'BackfillWorkflow'."
            )
        bf_status = await self._load_backfill_status(handle, desc.status)
        partitions: list[dict[str, Any]] = []
        if bf_status is not None:
            for tid, summary in bf_status.results.items():
                errors = [o.error for o in summary.outcomes.values() if o.error]
                partitions.append(
                    {
                        "task_id": tid,
                        "succeeded": summary.succeeded(),
                        "counts": {
                            st.value: cnt
                            for st, cnt in summary.counts().items()
                            if cnt > 0
                        },
                        "error": errors[0] if errors else None,
                    }
                )
        return {
            "workflow_id": desc.id,
            "run_id": desc.run_id,
            "status": _status_name(desc.status),
            "task_queue": desc.task_queue,
            "start_time": _iso(desc.start_time),
            "close_time": _iso(desc.close_time),
            "total": bf_status.total if bf_status else 0,
            "completed": bf_status.completed if bf_status else 0,
            "succeeded": bf_status.succeeded if bf_status else 0,
            "failed": bf_status.failed if bf_status else 0,
            "running": bf_status.running if bf_status else 0,
            "pending": bf_status.pending if bf_status else 0,
            "failed_task_ids": list(bf_status.failed_task_ids) if bf_status else [],
            "partitions": partitions,
        }

    async def cancel_backfill(
        self, workflow_id: str, run_id: str | None = None
    ) -> None:
        """Request cancellation of a running :class:`BackfillWorkflow`."""
        handle = self.client.get_workflow_handle(workflow_id, run_id=run_id)
        desc = await handle.describe()
        if desc.workflow_type != "BackfillWorkflow":
            raise ValueError(
                f"Refusing to cancel workflow {workflow_id!r} of type "
                f"{desc.workflow_type!r}; expected 'BackfillWorkflow'."
            )
        await handle.cancel()

    async def list_schedules(
        self, *, limit: int = _MAX_LIST_SCHEDULES_DEFAULT
    ) -> list[dict[str, Any]]:
        """List Temporal Schedules in the connected namespace (bounded by `limit`)."""
        entries: list[dict[str, Any]] = []
        iterator = await self.client.list_schedules()
        async for entry in iterator:
            if len(entries) >= limit:
                break
            sched = entry.schedule
            state = sched.state if sched is not None else None
            spec = sched.spec if sched is not None else None
            info = entry.info
            raw_next = (
                (getattr(info, "next_action_times", None) or ())
                if info is not None
                else ()
            )
            next_times = [_iso(dt) for dt in list(raw_next)[:3]]
            recent_raw = (
                (getattr(info, "recent_actions", None) or ())
                if info is not None
                else ()
            )
            recent_actions: list[dict[str, Any]] = []
            for act in list(recent_raw)[-3:]:
                recent_actions.append(
                    {
                        "scheduled_at": _iso(getattr(act, "scheduled_at", None)),
                        "started_at": _iso(getattr(act, "started_at", None)),
                    }
                )
            intervals_sec: list[float] = []
            if spec is not None and getattr(spec, "intervals", None):
                for iv in spec.intervals:
                    every = getattr(iv, "every", None)
                    if isinstance(every, timedelta):
                        intervals_sec.append(every.total_seconds())
            cron_exprs = (
                list(spec.cron_expressions)
                if spec is not None and getattr(spec, "cron_expressions", None)
                else []
            )
            entries.append(
                {
                    "id": entry.id,
                    "paused": bool(state.paused) if state is not None else False,
                    "note": state.note if state is not None else None,
                    "cron_expressions": cron_exprs,
                    "intervals_seconds": intervals_sec,
                    "time_zone_name": getattr(spec, "time_zone_name", None)
                    if spec is not None
                    else None,
                    "num_actions": int(getattr(info, "num_actions", 0) or 0)
                    if info is not None
                    else 0,
                    "next_action_times": [t for t in next_times if t],
                    "recent_actions": recent_actions,
                }
            )
        return entries

    async def _require_gooigi_schedule(self, schedule_id: str) -> Any:
        handle = self.client.get_schedule_handle(schedule_id)
        desc = await handle.describe()
        action = getattr(getattr(desc, "schedule", None), "action", None)
        wf_name = getattr(action, "workflow", None)
        if (
            not isinstance(action, ScheduleActionStartWorkflow)
            or wf_name != "DAGWorkflow"
        ):
            raise ValueError(
                f"Refusing to modify non-Gooigi schedule {schedule_id!r} "
                f"(workflow={wf_name!r}; expected 'DAGWorkflow')."
            )
        return handle

    async def pause_schedule(
        self, schedule_id: str, *, note: str | None = None
    ) -> None:
        handle = await self._require_gooigi_schedule(schedule_id)
        if note is not None:
            await handle.pause(note=note)
        else:
            await handle.pause()

    async def unpause_schedule(
        self, schedule_id: str, *, note: str | None = None
    ) -> None:
        handle = await self._require_gooigi_schedule(schedule_id)
        if note is not None:
            await handle.unpause(note=note)
        else:
            await handle.unpause()

    async def trigger_schedule(self, schedule_id: str) -> None:
        handle = await self._require_gooigi_schedule(schedule_id)
        await handle.trigger()

    async def delete_schedule(self, schedule_id: str) -> None:
        handle = await self._require_gooigi_schedule(schedule_id)
        await handle.delete()


def is_not_found_error(err: Exception) -> bool:
    """Return ``True`` if ``err`` is a Temporal gRPC NOT_FOUND error."""
    return isinstance(err, RPCError) and err.status.name == "NOT_FOUND"


__all__ = [
    "WORKFLOW_STATUS_QUERY_MAP",
    "GooigiInspector",
    "_coerce_resource_state",
    "_ensure_cwd_on_path",
    "_parse_lease_id",
    "inspect_task_spec",
    "is_not_found_error",
    "start_dag_workflow",
]
