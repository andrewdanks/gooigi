"""Helpers for connecting clients, running workers, resource managers, schedules, and backfills."""

from __future__ import annotations

import asyncio
from collections.abc import Awaitable, Callable, Sequence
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
from temporalio.runtime import PrometheusConfig, Runtime, TelemetryConfig
from temporalio.service import RPCError, RPCStatusCode
from temporalio.worker import Interceptor, Worker

from gooigi._formatting import (
    coerce_execution_summary,
    format_dag_static_details,
    format_dag_static_summary,
    format_resource_manager_static_details,
    format_resource_manager_static_summary,
)
from gooigi.activities import GooigiActivities
from gooigi.models import ExecutionSummary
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


async def _call_with_task_family_sa[T](
    client: Client,
    spec: TaskSpec,
    call: Callable[[TypedSearchAttributes | None], Awaitable[T]],
) -> T:
    """Invoke `call` with `GooigiTaskFamily` search attributes, falling back if unregistered."""
    sa = _task_family_search_attributes(client, spec)
    try:
        return await call(sa)
    except RPCError as err:
        if sa is not None and _is_unregistered_task_family_sa_error(err):
            _UNSUPPORTED_SA_CLIENTS.add(client)
            _logger.debug(
                "Search attribute %s is not registered on namespace %r; retrying without it.",
                GOOIGI_TASK_FAMILY_ATTR.name,
                client.namespace,
            )
            return await call(None)
        raise


def _dag_workflow_kwargs(
    dag_input: DAGRunInput,
    *,
    workflow_id: str,
    task_queue: str,
    id_conflict_policy: WorkflowIDConflictPolicy | None = None,
    id_reuse_policy: WorkflowIDReusePolicy | None = None,
    search_attributes: TypedSearchAttributes | None = None,
) -> dict[str, Any]:
    spec = dag_input.root
    kwargs: dict[str, Any] = {
        "id": workflow_id,
        "task_queue": task_queue,
        "memo": {"gooigi_root": spec.display_name()},
        "static_summary": format_dag_static_summary(spec),
        "static_details": format_dag_static_details(
            spec, dag_input.resource_manager_id
        ),
    }
    if id_conflict_policy is not None:
        kwargs["id_conflict_policy"] = id_conflict_policy
    if id_reuse_policy is not None:
        kwargs["id_reuse_policy"] = id_reuse_policy
    if search_attributes is not None:
        kwargs["search_attributes"] = search_attributes
    return kwargs


async def start_dag_workflow(
    client: Client,
    dag_input: DAGRunInput,
    *,
    task_queue: str = "default",
    workflow_id: str | None = None,
    id_conflict_policy: WorkflowIDConflictPolicy | None = None,
    id_reuse_policy: WorkflowIDReusePolicy | None = None,
) -> WorkflowHandle[DAGWorkflow, ExecutionSummary]:
    """Start a `DAGWorkflow` without waiting for completion and return its handle.

    Automatically populates Temporal UI static summary/details, workflow memo,
    and the `GooigiTaskFamily` search attribute (falling back cleanly if the
    search attribute is not registered on the namespace).
    """
    spec = dag_input.root
    wf_id = workflow_id or f"gooigi-{spec.class_name}-{uuid.uuid4().hex[:8]}"

    async def _start(
        sa: TypedSearchAttributes | None,
    ) -> WorkflowHandle[DAGWorkflow, ExecutionSummary]:
        kwargs = _dag_workflow_kwargs(
            dag_input,
            workflow_id=wf_id,
            task_queue=task_queue,
            id_conflict_policy=id_conflict_policy,
            id_reuse_policy=id_reuse_policy,
            search_attributes=sa,
        )
        return await client.start_workflow(DAGWorkflow.run, dag_input, **kwargs)

    return await _call_with_task_family_sa(client, spec, _start)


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
    runtime: Runtime | None = None,
    prometheus_bind_address: str | None = None,
) -> Client:
    """Connect a Temporal `Client` with optional TLS, mTLS, or Temporal Cloud API key.

    Falls back to standard environment variables when arguments are omitted:
    `TEMPORAL_ADDRESS`, `TEMPORAL_NAMESPACE`, `TEMPORAL_API_KEY`,
    `TEMPORAL_TLS`, `TEMPORAL_TLS_CERT`, `TEMPORAL_TLS_KEY`,
    `TEMPORAL_TLS_CA`, and `TEMPORAL_PROMETHEUS_ADDRESS`.

    Args:
        target_host: Temporal frontend `host:port` (default `$TEMPORAL_ADDRESS`
            or `"localhost:7233"`).
        namespace: Temporal namespace (default `$TEMPORAL_NAMESPACE` or
            `"default"`).
        api_key: Temporal Cloud API key (default `$TEMPORAL_API_KEY`).
            Auto-enables TLS unless `tls` is explicitly set.
        tls: `True`/`False` or an explicit `temporalio.client.TLSConfig`.
        tls_client_cert: Path to client certificate PEM file for mTLS.
        tls_client_key: Path to client private key PEM file for mTLS.
        tls_server_root_ca: Path to server root CA PEM file.
        data_converter: Optional custom Temporal `DataConverter`.
        runtime: Optional custom Temporal `Runtime` (e.g. for OpenTelemetry or
            custom Prometheus telemetry). Mutually exclusive with
            `prometheus_bind_address`.
        prometheus_bind_address: Optional `host:port` address to expose
            Temporal SDK Prometheus metrics. Mutually exclusive with `runtime`.

    Returns:
        A connected `temporalio.client.Client`.

    Raises:
        ValueError: If both `runtime` and `prometheus_bind_address` are provided.
    """
    if runtime is not None and prometheus_bind_address:
        raise ValueError("Cannot specify both 'runtime' and 'prometheus_bind_address'.")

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
    resolved_prom_addr = (
        prometheus_bind_address
        if prometheus_bind_address is not None
        else (
            None
            if runtime is not None
            else os.environ.get("TEMPORAL_PROMETHEUS_ADDRESS")
        )
    )
    if runtime is not None:
        kwargs["runtime"] = runtime
    elif resolved_prom_addr:  # pragma: no cover - requires real socket bind
        kwargs["runtime"] = Runtime(
            telemetry=TelemetryConfig(
                metrics=PrometheusConfig(bind_address=resolved_prom_addr)
            )
        )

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
    """Create a Temporal `Worker` configured for Gooigi workflows and activities.

    Set `include_workflows=False` to spin up a specialized activity-only worker
    pool (for example, `task_queue="gpu"`). Pass `allowed_modules` to restrict
    which Python module prefixes this worker is permitted to import when
    executing task specs.

    Args:
        client: Connected Temporal `Client`.
        task_queue: Temporal task queue to poll (default `"default"`).
        include_workflows: Register `DAGWorkflow` and `ResourceManagerWorkflow`
            on this worker (default `True`).
        heartbeat_interval_seconds: Seconds between automatic background
            heartbeats for running tasks (default `5.0`).
        max_concurrent_activities: Cap on simultaneous activity executions.
        max_concurrent_workflow_tasks: Cap on simultaneous workflow tasks.
        graceful_shutdown_timeout: Grace period to drain in-flight activities
            on shutdown.
        activity_executor: Custom `concurrent.futures.Executor` for sync tasks.
        interceptors: Optional sequence of Temporal worker interceptors.
        allowed_modules: Optional module prefix allowlist (e.g.
            `["my_company.pipelines"]`).

    Returns:
        A configured `temporalio.worker.Worker` ready to run via `async with`
        or `await worker.run()`.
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
            activities.resolve_spec,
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
    """Start the global `ResourceManagerWorkflow` if not already running.

    Args:
        client: Connected Temporal `Client`.
        capacity: Mapping of logical resource names to maximum concurrent units
            (e.g. `{"postgres": 2, "gpu": 1}`).
        workflow_id: Entity workflow ID (default `DEFAULT_RESOURCE_MANAGER_ID`).
        task_queue: Temporal task queue hosting `ResourceManagerWorkflow`.
        continue_as_new_threshold: Operation count before history rotation.
        lease_ttl_seconds: Lease expiration TTL in seconds for self-healing
            leaked leases, or `None` to disable TTL expiration.
        sync_capacity: If `True` and the workflow is already running, push
            `capacity` via the `set_capacity` signal.

    Returns:
        The `WorkflowHandle` for the running `ResourceManagerWorkflow`.
    """
    state = ResourceState(
        capacity=dict(capacity),
        continue_as_new_threshold=continue_as_new_threshold,
        lease_ttl_seconds=lease_ttl_seconds,
    )
    try:
        return await client.start_workflow(
            ResourceManagerWorkflow.run,
            state,
            id=workflow_id,
            task_queue=task_queue,
            static_summary=format_resource_manager_static_summary(capacity),
            static_details=format_resource_manager_static_details(
                capacity, continue_as_new_threshold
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
    """Decode the structured `ExecutionSummary` attached to a failed DAG workflow.

    Args:
        err: `WorkflowFailureError` raised by `run_task()` or `handle.result()`.

    Returns:
        The decoded `ExecutionSummary` if `err` was caused by a `DAGFailed`
        application error, otherwise `None`.
    """
    cause = err.cause
    if not isinstance(cause, ApplicationError) or cause.type != "DAGFailed":
        return None
    if not cause.details:
        return None
    try:
        return coerce_execution_summary(cause.details[0])
    except TypeError:
        return None


def deterministic_workflow_id(spec: TaskSpec) -> str:
    """Return a deterministic workflow ID derived from `spec.task_id()`.

    Args:
        spec: Serialized `TaskSpec` for the root task.

    Returns:
        Workflow ID in the form `gooigi-<ClassName>-<digest>`.
    """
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
    resource_acquire_timeout_seconds: int = 86400,
) -> ExecutionSummary:
    """Execute a `Task` DAG via `DAGWorkflow` and wait for its `ExecutionSummary`.

    Sets the `GooigiTaskFamily` keyword search attribute automatically when
    registered on the namespace.

    Args:
        client: Connected Temporal `Client`.
        task: Root `Task` instance to execute.
        task_queue: Temporal task queue for `DAGWorkflow` and default task
            activities (default `"default"`).
        workflow_id: Explicit Temporal workflow ID. Auto-generated when `None`.
        deduplicate: If `True`, derive a deterministic workflow ID from
            `TaskSpec.task_id()` and attach to any already-running execution
            (`WorkflowIDConflictPolicy.USE_EXISTING`).
        id_conflict_policy: Override Temporal `WorkflowIDConflictPolicy`.
        id_reuse_policy: Override Temporal `WorkflowIDReusePolicy`.
        resource_manager_id: Workflow ID of a running `ResourceManagerWorkflow`
            when tasks declare `TaskConfig(resources=...)`.
        fail_workflow_on_task_error: If `True` (default), raise
            `WorkflowFailureError` (carrying the `ExecutionSummary`) when any
            task fails. Set `False` to return the summary cleanly instead.
        max_attempts: Default max attempts for `run()` activities (default `1`).
        check_max_attempts: Max attempts for read-only `is_complete()` /
            `requires()` checks (default `3`).
        activity_timeout_seconds: Default start-to-close timeout in seconds for
            `run()` activities (default `3600`).
        heartbeat_timeout_seconds: Default heartbeat timeout in seconds
            (default `30`).
        max_dynamic_waves: Maximum dynamic `yield` waves per task (default `100`).
        lease_renew_interval_seconds: Interval in seconds between resource
            lease renewals, or `None` to disable renewal (default `1200.0`).
        resource_acquire_timeout_seconds: Maximum wait in seconds to acquire
            logical resources (default `86400`).

    Returns:
        The completed `ExecutionSummary`.

    Raises:
        WorkflowFailureError: When `fail_workflow_on_task_error=True` and one
            or more tasks fail (use `extract_summary_from_error()` to inspect).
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
        resource_acquire_timeout_seconds=resource_acquire_timeout_seconds,
    )

    async def _execute(sa: TypedSearchAttributes | None) -> ExecutionSummary:
        kwargs = _dag_workflow_kwargs(
            dag_input,
            workflow_id=wf_id,
            task_queue=task_queue,
            id_conflict_policy=resolved_conflict,
            id_reuse_policy=id_reuse_policy,
            search_attributes=sa,
        )
        return await client.execute_workflow(DAGWorkflow.run, dag_input, **kwargs)

    return await _call_with_task_family_sa(client, spec, _execute)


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
    resource_acquire_timeout_seconds: int = 86400,
    paused: bool = False,
) -> ScheduleHandle:
    """Create a Temporal Schedule that runs a `Task` on a recurring cadence.

    Args:
        client: Connected Temporal `Client`.
        task: Root `Task` instance to schedule.
        schedule_id: Unique Temporal Schedule identifier.
        cron_expressions: One or more cron strings (e.g. `["0 2 * * *"]`).
            Provide at least one of `cron_expressions` or `interval`.
        interval: Recurring interval (e.g. `timedelta(hours=1)`).
        overlap_policy: Temporal `ScheduleOverlapPolicy` (default `SKIP` so a
            slow run does not overlap with the next fire).
        logical_date_param: Optional root parameter name (e.g. `"run_date"`)
            populated from each fire's `TemporalScheduledStartTime`.
        logical_date_format: `"date"` (`YYYY-MM-DD`) or `"datetime"` (ISO-8601)
            for `logical_date_param`.
        task_queue: Temporal task queue (default `"default"`).
        workflow_id_prefix: Prefix for workflow IDs started by this schedule.
        resource_manager_id: Workflow ID of a running `ResourceManagerWorkflow`.
        fail_workflow_on_task_error: Whether scheduled runs fail the workflow
            on task errors (default `True`).
        max_attempts: Default max attempts for `run()` activities.
        check_max_attempts: Max attempts for `is_complete()`/`requires()`.
        activity_timeout_seconds: Default `run()` start-to-close timeout (s).
        heartbeat_timeout_seconds: Default heartbeat timeout (s).
        max_dynamic_waves: Maximum dynamic `yield` waves per task.
        lease_renew_interval_seconds: Lease renewal interval (s) or `None`.
        resource_acquire_timeout_seconds: Max wait to acquire resources (s).
        paused: If `True`, create the schedule in a paused state.

    Returns:
        A `temporalio.client.ScheduleHandle` for the created schedule.

    Raises:
        ValueError: If neither `cron_expressions` nor `interval` is provided.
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
        resource_acquire_timeout_seconds=resource_acquire_timeout_seconds,
        logical_date_param=logical_date_param,
        logical_date_format=logical_date_format,
    )
    intervals = [ScheduleIntervalSpec(every=interval)] if interval is not None else []

    async def _create(sa: TypedSearchAttributes | None) -> ScheduleHandle:
        action_kwargs: dict[str, Any] = {
            "id": wf_prefix,
            "task_queue": task_queue,
            "memo": {"gooigi_root": spec.display_name()},
        }
        if sa is not None:
            action_kwargs["typed_search_attributes"] = sa
        schedule = Schedule(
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
        return await client.create_schedule(schedule_id, schedule)

    handle = await _call_with_task_family_sa(client, spec, _create)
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
    resource_acquire_timeout_seconds: int = 86400,
) -> dict[str, ExecutionSummary]:
    """Run a batch of `Task` DAGs (e.g., date partitions) with bounded concurrency.

    Args:
        client: Connected Temporal `Client`.
        tasks: Sequence of root `Task` instances to execute.
        max_concurrency: Maximum concurrent DAG workflows in flight (default `4`).
        task_queue: Temporal task queue (default `"default"`).
        deduplicate: Derive deterministic workflow IDs and attach to existing runs.
        id_conflict_policy: Override Temporal `WorkflowIDConflictPolicy`.
        id_reuse_policy: Override Temporal `WorkflowIDReusePolicy`.
        resource_manager_id: Workflow ID of a running `ResourceManagerWorkflow`.
        fail_workflow_on_task_error: Whether individual partition workflows fail
            on task errors (default `False`).
        max_attempts: Default max attempts for `run()` activities.
        check_max_attempts: Max attempts for `is_complete()`/`requires()`.
        activity_timeout_seconds: Default `run()` start-to-close timeout (s).
        heartbeat_timeout_seconds: Default heartbeat timeout (s).
        max_dynamic_waves: Maximum dynamic `yield` waves per task.
        lease_renew_interval_seconds: Lease renewal interval (s) or `None`.
        resource_acquire_timeout_seconds: Max wait to acquire resources (s).

    Returns:
        Mapping from each root task's `TaskSpec.task_id()` to its
        `ExecutionSummary`.

    Raises:
        ValueError: If `max_concurrency < 1`.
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
                    resource_acquire_timeout_seconds=resource_acquire_timeout_seconds,
                )
            except WorkflowFailureError as err:
                extracted = extract_summary_from_error(err)
                if extracted is None:
                    raise
                summary = extracted
            results[tid] = summary

    await asyncio.gather(*(_run_one(t) for t in tasks))
    return results
