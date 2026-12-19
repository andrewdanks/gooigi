"""Helpers for connecting clients, running workers, resource managers, schedules, and backfills."""

from __future__ import annotations

import asyncio
from collections.abc import Sequence
from concurrent.futures import Executor
from datetime import timedelta
import os
from pathlib import Path
from typing import Any
import uuid

from temporalio.client import (
    Client,
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleHandle,
    ScheduleIntervalSpec,
    ScheduleSpec,
    TLSConfig,
    WorkflowFailureError,
    WorkflowHandle,
)
from temporalio.converter import DataConverter
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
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
) -> Worker:
    """Create a Temporal :class:`Worker` configured for Gooigi.

    Set ``include_workflows=False`` to spin up a specialized activity-only
    worker pool (for example, ``task_queue="gpu"``).
    """
    activities = GooigiActivities(
        client, heartbeat_interval_seconds=heartbeat_interval_seconds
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


async def run_task(
    client: Client,
    task: Task,
    *,
    task_queue: str = "default",
    workflow_id: str | None = None,
    resource_manager_id: str | None = None,
    fail_workflow_on_task_error: bool = True,
    max_attempts: int = 1,
    activity_timeout_seconds: int = 3600,
    heartbeat_timeout_seconds: int = 30,
    max_dynamic_waves: int = 100,
    lease_renew_interval_seconds: float | None = 1200.0,
) -> ExecutionSummary:
    """Execute a :class:`Task` DAG via :class:`DAGWorkflow`.

    By default ``fail_workflow_on_task_error=True`` so failed tasks fail the
    Temporal workflow execution (with the formatted ASCII summary as the
    error message and structured :class:`ExecutionSummary` in error details).
    """
    spec = TaskSpec.from_task(task)
    wf_id = workflow_id or f"gooigi-{spec.class_name}-{uuid.uuid4().hex[:8]}"
    return await client.execute_workflow(
        DAGWorkflow.run,
        DAGRunInput(
            root=spec,
            resource_manager_id=resource_manager_id,
            fail_workflow_on_task_error=fail_workflow_on_task_error,
            max_attempts=max_attempts,
            activity_timeout_seconds=activity_timeout_seconds,
            heartbeat_timeout_seconds=heartbeat_timeout_seconds,
            max_dynamic_waves=max_dynamic_waves,
            lease_renew_interval_seconds=lease_renew_interval_seconds,
        ),
        id=wf_id,
        task_queue=task_queue,
        memo={"gooigi_root": spec.display_name()},
        static_summary=f"Gooigi DAG: {spec.display_name()}",
        static_details=(
            f"**Root task:** `{spec.task_id()}`\n\n"
            f"**Resource manager:** `{resource_manager_id or 'none'}`"
        ),
    )


async def schedule_task(
    client: Client,
    task: Task,
    *,
    schedule_id: str,
    cron_expressions: Sequence[str] = (),
    interval: timedelta | None = None,
    task_queue: str = "default",
    workflow_id_prefix: str | None = None,
    resource_manager_id: str | None = None,
    fail_workflow_on_task_error: bool = True,
    max_attempts: int = 1,
    activity_timeout_seconds: int = 3600,
    heartbeat_timeout_seconds: int = 30,
    max_dynamic_waves: int = 100,
    lease_renew_interval_seconds: float | None = 1200.0,
    paused: bool = False,
) -> ScheduleHandle:
    """Create a Temporal Schedule that runs a :class:`Task` on a recurring cadence.

    Provide at least one of ``cron_expressions`` (e.g. ``["0 2 * * *"]``) or
    ``interval`` (e.g. ``timedelta(hours=1)``).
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
        activity_timeout_seconds=activity_timeout_seconds,
        heartbeat_timeout_seconds=heartbeat_timeout_seconds,
        max_dynamic_waves=max_dynamic_waves,
        lease_renew_interval_seconds=lease_renew_interval_seconds,
    )
    intervals = [ScheduleIntervalSpec(every=interval)] if interval is not None else []
    schedule = Schedule(
        action=ScheduleActionStartWorkflow(
            DAGWorkflow.run,
            dag_input,
            id=wf_prefix,
            task_queue=task_queue,
            memo={"gooigi_root": spec.display_name()},
        ),
        spec=ScheduleSpec(
            cron_expressions=list(cron_expressions),
            intervals=intervals,
        ),
    )
    handle = await client.create_schedule(schedule_id, schedule)
    if paused:
        await handle.pause(note="Created in paused state")
    return handle


async def run_backfill(
    client: Client,
    tasks: Sequence[Task],
    *,
    max_concurrency: int = 4,
    task_queue: str = "default",
    resource_manager_id: str | None = None,
    fail_workflow_on_task_error: bool = False,
    max_attempts: int = 1,
    activity_timeout_seconds: int = 3600,
    heartbeat_timeout_seconds: int = 30,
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
                    resource_manager_id=resource_manager_id,
                    fail_workflow_on_task_error=fail_workflow_on_task_error,
                    max_attempts=max_attempts,
                    activity_timeout_seconds=activity_timeout_seconds,
                    heartbeat_timeout_seconds=heartbeat_timeout_seconds,
                )
            except WorkflowFailureError as err:
                extracted = extract_summary_from_error(err)
                if extracted is None:
                    raise
                summary = extracted
            results[tid] = summary

    await asyncio.gather(*(_run_one(t) for t in tasks))
    return results
