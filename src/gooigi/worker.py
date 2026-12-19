"""Helpers for connecting clients, running workers, resource managers, schedules, and backfills."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from concurrent.futures import Executor
from datetime import timedelta
import logging
import os
from pathlib import Path
from typing import Any
import uuid
import weakref

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleHandle,
    ScheduleIntervalSpec,
    ScheduleOverlapPolicy,
    SchedulePolicy,
    ScheduleSpec,
    TLSConfig,
    WorkflowFailureError,
    WorkflowHandle,
)
from temporalio.common import (
    SearchAttributeKey,
    SearchAttributePair,
    TypedSearchAttributes,
    WorkflowIDConflictPolicy,
    WorkflowIDReusePolicy,
)
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Interceptor, Worker

from gooigi.activities import GooigiActivities
from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.resources import (
    DEFAULT_RESOURCE_MANAGER_ID,
    ResourceManagerWorkflow,
    ResourceState,
)
from gooigi.spec import TaskSpec
from gooigi.task import Task
from gooigi.workflow import DAGRunInput, DAGWorkflow

_logger = logging.getLogger(__name__)

GOOIGI_TASK_FAMILY_ATTR = SearchAttributeKey.for_keyword("GooigiTaskFamily")

_UNSUPPORTED_SA_CLIENTS: weakref.WeakSet[Client] = weakref.WeakSet()


def _task_family_search_attributes(
    client: Client, spec: TaskSpec
) -> TypedSearchAttributes | None:
    if client in _UNSUPPORTED_SA_CLIENTS:
        return None
    return TypedSearchAttributes(
        [SearchAttributePair(GOOIGI_TASK_FAMILY_ATTR, spec.class_name)]
    )


def _is_unregistered_task_family_sa_error(err: RPCError) -> bool:
    return (
        err.status == RPCStatusCode.INVALID_ARGUMENT
        and GOOIGI_TASK_FAMILY_ATTR.name in str(err)
    )


async def connect_client(
    target_host: str | None = None,
    *,
    namespace: str | None = None,
    api_key: str | None = None,
    tls: bool | TLSConfig | None = None,
    tls_client_cert: str | Path | None = None,
    tls_client_key: str | Path | None = None,
    tls_server_root_ca: str | Path | None = None,
    data_converter: DataConverter | None = None,
) -> Client:
    """Connect a Temporal :class:`Client` with optional TLS, mTLS, or Temporal Cloud API key.

    Falls back to standard environment variables when arguments are omitted:
    ``TEMPORAL_ADDRESS``, ``TEMPORAL_NAMESPACE``, ``TEMPORAL_API_KEY``,
    ``TEMPORAL_TLS``, ``TEMPORAL_TLS_CERT``, ``TEMPORAL_TLS_KEY``, and
    ``TEMPORAL_TLS_CA``.
    """
    resolved_host = (
        target_host or os.environ.get("TEMPORAL_ADDRESS") or "localhost:7233"
    )
    resolved_ns = namespace or os.environ.get("TEMPORAL_NAMESPACE") or "default"
    resolved_api_key = (
        api_key if api_key is not None else os.environ.get("TEMPORAL_API_KEY")
    )
    resolved_cert = tls_client_cert or os.environ.get("TEMPORAL_TLS_CERT")
    resolved_key = tls_client_key or os.environ.get("TEMPORAL_TLS_KEY")
    resolved_ca = tls_server_root_ca or os.environ.get("TEMPORAL_TLS_CA")

    resolved_tls: bool | TLSConfig = False
    if isinstance(tls, TLSConfig):
        resolved_tls = tls
    elif resolved_cert or resolved_key or resolved_ca:
        client_cert = Path(resolved_cert).read_bytes() if resolved_cert else None
        client_key = Path(resolved_key).read_bytes() if resolved_key else None
        root_ca = Path(resolved_ca).read_bytes() if resolved_ca else None
        resolved_tls = TLSConfig(
            server_root_ca_cert=root_ca,
            client_cert=client_cert,
            client_private_key=client_key,
        )
    elif tls is True or (
        tls is None
        and (
            resolved_api_key is not None
            or os.environ.get("TEMPORAL_TLS", "").strip().lower()
            in ("1", "true", "yes")
        )
    ):
        resolved_tls = True

    kwargs: dict[str, Any] = {
        "namespace": resolved_ns,
        "tls": resolved_tls,
    }
    if resolved_api_key:
        kwargs["api_key"] = resolved_api_key
    if data_converter is not None:
        kwargs["data_converter"] = data_converter

    return await Client.connect(resolved_host, **kwargs)


def create_worker(
    client: Client,
    task_queue: str = "default",
    *,
    include_workflows: bool = True,
    heartbeat_interval_seconds: float = 5.0,
    max_concurrent_activities: int | None = None,
    max_concurrent_workflow_tasks: int | None = None,
    graceful_shutdown_timeout: timedelta | None = None,
    activity_executor: Executor | None = None,
    interceptors: Sequence[Interceptor] = (),
    allowed_modules: Sequence[str] | None = None,
) -> Worker:
    """Create a Temporal :class:`Worker` configured for Gooigi.

    Set ``include_workflows=False`` to spin up a specialized activity-only
    worker pool (for example, ``task_queue="gpu"``). Pass ``allowed_modules``
    to restrict which Python module prefixes this worker is permitted to
    import when executing task specs.
    """
    activities = GooigiActivities(
        client,
        heartbeat_interval_seconds=heartbeat_interval_seconds,
        activity_executor=activity_executor,
        allowed_modules=allowed_modules,
    )
    workflows = [DAGWorkflow, ResourceManagerWorkflow] if include_workflows else []
    kwargs: dict[str, Any] = {
        "task_queue": task_queue,
        "workflows": workflows,
        "activities": [
            activities.is_complete,
            activities.requires,
            activities.run,
            activities.acquire_resources,
            activities.renew_resource_lease,
        ],
        "max_concurrent_activities": max_concurrent_activities,
        "max_concurrent_workflow_tasks": max_concurrent_workflow_tasks,
        "activity_executor": activity_executor,
        "interceptors": list(interceptors),
    }
    if graceful_shutdown_timeout is not None:
        kwargs["graceful_shutdown_timeout"] = graceful_shutdown_timeout
    return Worker(client, **kwargs)


async def ensure_resource_manager(
    client: Client,
    capacity: dict[str, int],
    *,
    workflow_id: str = DEFAULT_RESOURCE_MANAGER_ID,
    task_queue: str = "default",
    continue_as_new_threshold: int = 500,
    lease_ttl_seconds: float | None = 3600.0,
    sync_capacity: bool = False,
) -> WorkflowHandle[ResourceManagerWorkflow, None]:
    """Start the global :class:`ResourceManagerWorkflow` if not already running.

    Set ``sync_capacity=True`` to push updated ``capacity`` limits via the
    ``set_capacity`` signal when the workflow is already running.
    """
    state = ResourceState(
        capacity=dict(capacity),
        continue_as_new_threshold=continue_as_new_threshold,
        lease_ttl_seconds=lease_ttl_seconds,
    )
    cap_summary = ", ".join(f"{k}={v}" for k, v in sorted(capacity.items()))
    try:
        return await client.start_workflow(
            ResourceManagerWorkflow.run,
            state,
            id=workflow_id,
            task_queue=task_queue,
            static_summary=f"Resource Manager ({cap_summary})",
            static_details=(
                f"**Capacity:** `{dict(capacity)}`\n\n"
                f"**Continue-As-New threshold:** `{continue_as_new_threshold}` ops"
            ),
        )
    except WorkflowAlreadyStartedError:
        handle: WorkflowHandle[Any, Any] = client.get_workflow_handle(workflow_id)
        if sync_capacity:
            await handle.signal(ResourceManagerWorkflow.set_capacity, dict(capacity))
        return handle


def extract_summary_from_error(
    err: WorkflowFailureError,
) -> ExecutionSummary | None:
    """Decode the structured :class:`ExecutionSummary` attached to a failed DAG workflow."""
    cause = err.cause
    if not isinstance(cause, ApplicationError) or cause.type != "DAGFailed":
        return None
    if not cause.details:
        return None

    raw = cause.details[0]
    if isinstance(raw, ExecutionSummary):
        return raw
    if isinstance(raw, dict):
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
    return None


def deterministic_workflow_id(spec: TaskSpec) -> str:
    """Return a deterministic workflow ID derived from ``spec.task_id()``."""
    digest = spec.task_id().rsplit(":", 1)[-1]
    return f"gooigi-{spec.class_name}-{digest}"


async def run_task(
    client: Client,
    task: Task,
    *,
    task_queue: str = "default",
    workflow_id: str | None = None,
    deduplicate: bool = False,
    id_conflict_policy: WorkflowIDConflictPolicy | None = None,
    id_reuse_policy: WorkflowIDReusePolicy | None = None,
    resource_manager_id: str | None = None,
    fail_workflow_on_task_error: bool = True,
    max_attempts: int = 1,
    check_max_attempts: int = 3,
    activity_timeout_seconds: int = 3600,
    heartbeat_timeout_seconds: int = 30,
    max_dynamic_waves: int = 100,
    lease_renew_interval_seconds: float | None = 1200.0,
) -> ExecutionSummary:
    """Execute a :class:`Task` DAG via :class:`DAGWorkflow`.

    * Set ``deduplicate=True`` to derive a deterministic workflow ID from
      ``TaskSpec.task_id()`` and attach to any already-running execution of
      the same root task (``WorkflowIDConflictPolicy.USE_EXISTING``).
    * ``max_attempts`` defaults to ``1`` for ``run()``; transient failures in
      read-only ``is_complete()`` / ``requires()`` checks retry up to
      ``check_max_attempts`` (default ``3``).
    * Sets the ``GooigiTaskFamily`` keyword search attribute automatically when
      registered on the namespace.
    """
    spec = TaskSpec.from_task(task)
    if workflow_id is not None:
        wf_id = workflow_id
    elif deduplicate:
        wf_id = deterministic_workflow_id(spec)
    else:
        wf_id = f"gooigi-{spec.class_name}-{uuid.uuid4().hex[:8]}"

    resolved_conflict = id_conflict_policy
    if deduplicate and resolved_conflict is None:
        resolved_conflict = WorkflowIDConflictPolicy.USE_EXISTING

    dag_input = DAGRunInput(
        root=spec,
        resource_manager_id=resource_manager_id,
        fail_workflow_on_task_error=fail_workflow_on_task_error,
        max_attempts=max_attempts,
        check_max_attempts=check_max_attempts,
        activity_timeout_seconds=activity_timeout_seconds,
        heartbeat_timeout_seconds=heartbeat_timeout_seconds,
        max_dynamic_waves=max_dynamic_waves,
        lease_renew_interval_seconds=lease_renew_interval_seconds,
    )

    kwargs: dict[str, Any] = {
        "id": wf_id,
        "task_queue": task_queue,
        "memo": {"gooigi_root": spec.display_name()},
        "static_summary": f"Gooigi DAG: {spec.display_name()}",
        "static_details": (
            f"**Root task:** `{spec.task_id()}`\n\n"
            f"**Resource manager:** `{resource_manager_id or 'none'}`"
        ),
    }
    if resolved_conflict is not None:
        kwargs["id_conflict_policy"] = resolved_conflict
    if id_reuse_policy is not None:
        kwargs["id_reuse_policy"] = id_reuse_policy

    sa = _task_family_search_attributes(client, spec)
    if sa is not None:
        kwargs["search_attributes"] = sa

    try:
        return await client.execute_workflow(DAGWorkflow.run, dag_input, **kwargs)
    except RPCError as err:
        if sa is not None and _is_unregistered_task_family_sa_error(err):
            _UNSUPPORTED_SA_CLIENTS.add(client)
            _logger.debug(
                "Search attribute %s is not registered on namespace %r; retrying without it.",
                GOOIGI_TASK_FAMILY_ATTR.name,
                client.namespace,
            )
            kwargs.pop("search_attributes", None)
            return await client.execute_workflow(DAGWorkflow.run, dag_input, **kwargs)
        raise


async def schedule_task(
    client: Client,
    task: Task,
    *,
    schedule_id: str,
    cron_expressions: Sequence[str] = (),
    interval: timedelta | None = None,
    overlap_policy: ScheduleOverlapPolicy = ScheduleOverlapPolicy.SKIP,
    logical_date_param: str | None = None,
    logical_date_format: str = "date",
    task_queue: str = "default",
    workflow_id_prefix: str | None = None,
    resource_manager_id: str | None = None,
    fail_workflow_on_task_error: bool = True,
    max_attempts: int = 1,
    check_max_attempts: int = 3,
    activity_timeout_seconds: int = 3600,
    heartbeat_timeout_seconds: int = 30,
    max_dynamic_waves: int = 100,
    lease_renew_interval_seconds: float | None = 1200.0,
    paused: bool = False,
) -> ScheduleHandle:
    """Create a Temporal Schedule that runs a :class:`Task` on a recurring cadence.

    * Provide at least one of ``cron_expressions`` (e.g. ``["0 2 * * *"]``) or
      ``interval`` (e.g. ``timedelta(hours=1)``).
    * ``overlap_policy`` defaults to :attr:`ScheduleOverlapPolicy.SKIP` so a
      slow run does not overlap with the next scheduled fire.
    * Set ``logical_date_param`` (e.g. ``"run_date"``) to inject each fire's
      ``TemporalScheduledStartTime`` (formatted as ISO ``YYYY-MM-DD`` when
      ``logical_date_format="date"`` or full ISO-8601 when ``"datetime"``) into
      the root task's parameters at workflow start.
    """
    if not cron_expressions and interval is None:
        raise ValueError("Provide at least one of 'cron_expressions' or 'interval'.")

    spec = TaskSpec.from_task(task)
    wf_prefix = workflow_id_prefix or f"gooigi-sched-{spec.class_name}"
    dag_input = DAGRunInput(
        root=spec,
        resource_manager_id=resource_manager_id,
        fail_workflow_on_task_error=fail_workflow_on_task_error,
        max_attempts=max_attempts,
        check_max_attempts=check_max_attempts,
        activity_timeout_seconds=activity_timeout_seconds,
        heartbeat_timeout_seconds=heartbeat_timeout_seconds,
        max_dynamic_waves=max_dynamic_waves,
        lease_renew_interval_seconds=lease_renew_interval_seconds,
        logical_date_param=logical_date_param,
        logical_date_format=logical_date_format,
    )
    intervals = [ScheduleIntervalSpec(every=interval)] if interval is not None else []
    sa = _task_family_search_attributes(client, spec)

    def _build_schedule(
        search_attributes: TypedSearchAttributes | None,
    ) -> Schedule:
        action_kwargs: dict[str, Any] = {
            "id": wf_prefix,
            "task_queue": task_queue,
            "memo": {"gooigi_root": spec.display_name()},
        }
        if search_attributes is not None:
            action_kwargs["typed_search_attributes"] = search_attributes
        return Schedule(
            action=ScheduleActionStartWorkflow(
                DAGWorkflow.run,
                dag_input,
                **action_kwargs,
            ),
            spec=ScheduleSpec(
                cron_expressions=list(cron_expressions),
                intervals=intervals,
            ),
            policy=SchedulePolicy(overlap=overlap_policy),
        )

    try:
        handle = await client.create_schedule(schedule_id, _build_schedule(sa))
    except RPCError as err:
        if sa is not None and _is_unregistered_task_family_sa_error(err):
            _UNSUPPORTED_SA_CLIENTS.add(client)
            handle = await client.create_schedule(schedule_id, _build_schedule(None))
        else:
            raise
    if paused:
        await handle.pause(note="Created in paused state")
    return handle


async def run_backfill(
    client: Client,
    tasks: Sequence[Task],
    *,
    max_concurrency: int = 4,
    task_queue: str = "default",
    deduplicate: bool = False,
    id_conflict_policy: WorkflowIDConflictPolicy | None = None,
    id_reuse_policy: WorkflowIDReusePolicy | None = None,
    resource_manager_id: str | None = None,
    fail_workflow_on_task_error: bool = False,
    max_attempts: int = 1,
    check_max_attempts: int = 3,
    activity_timeout_seconds: int = 3600,
    heartbeat_timeout_seconds: int = 30,
    max_dynamic_waves: int = 100,
    lease_renew_interval_seconds: float | None = 1200.0,
) -> dict[str, ExecutionSummary]:
    """Run a batch of :class:`Task` DAGs (e.g., date partitions) with bounded concurrency.

    Returns a mapping from each root task's :meth:`TaskSpec.task_id` to its
    :class:`ExecutionSummary`.
    """
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be >= 1")

    semaphore = asyncio.Semaphore(max_concurrency)
    results: dict[str, ExecutionSummary] = {}

    async def _run_one(task: Task) -> None:
        spec = TaskSpec.from_task(task)
        tid = spec.task_id()
        async with semaphore:
            try:
                summary = await run_task(
                    client,
                    task,
                    task_queue=task_queue,
                    deduplicate=deduplicate,
                    id_conflict_policy=id_conflict_policy,
                    id_reuse_policy=id_reuse_policy,
                    resource_manager_id=resource_manager_id,
                    fail_workflow_on_task_error=fail_workflow_on_task_error,
                    max_attempts=max_attempts,
                    check_max_attempts=check_max_attempts,
                    activity_timeout_seconds=activity_timeout_seconds,
                    heartbeat_timeout_seconds=heartbeat_timeout_seconds,
                    max_dynamic_waves=max_dynamic_waves,
                    lease_renew_interval_seconds=lease_renew_interval_seconds,
                )
            except WorkflowFailureError as err:
                extracted = extract_summary_from_error(err)
                if extracted is None:
                    raise
                summary = extracted
            results[tid] = summary

    await asyncio.gather(*(_run_one(t) for t in tasks))
    return results
