"""Helpers for connecting clients, running workers, resource managers, schedules, and backfills."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Awaitable, Callable, Sequence
from concurrent.futures import Executor, ThreadPoolExecutor
import contextlib
from dataclasses import dataclass
from datetime import timedelta
import importlib
import json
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
from gooigi.backfill import BackfillInput, BackfillStatus, BackfillWorkflow
from gooigi.models import ExecutionSummary
from gooigi.resources import (
    DEFAULT_RESOURCE_MANAGER_ID,
    ResourceManagerWorkflow,
    ResourceState,
)
from gooigi.spec import TaskSpec
from gooigi.task import Task
from gooigi.workflow import DAGRunInput, DAGWorkflow


@dataclass(frozen=True)
class RunOptions:
    """Reusable DAG execution policy options for `run_task`, `schedule_task`, and backfill APIs.

    Attributes:
        task_queue: Temporal task queue for `DAGWorkflow` and default task activities.
        resource_manager_id: Workflow ID of a running `ResourceManagerWorkflow` when
            tasks declare `TaskConfig(resources=...)`.
        fail_workflow_on_task_error: If `True`, fail the workflow (with
            `ApplicationError(type="DAGFailed")`) when any task fails.
        max_attempts: Default max attempts for `run()` activities.
        check_max_attempts: Max attempts for read-only `is_complete()` / `requires()` checks.
        activity_timeout_seconds: Default start-to-close timeout (s) for `run()` activities.
        heartbeat_timeout_seconds: Default heartbeat timeout (s) for `run()` activities.
        max_dynamic_waves: Maximum dynamic `yield` waves per task.
        lease_renew_interval_seconds: Interval (s) between resource lease renewals, or `None`.
        resource_acquire_timeout_seconds: Maximum wait (s) to acquire logical resources.
        force: If `True`, bypass `is_complete()` pruning on the root task so it
            re-runs even if its output already exists.
        force_upstream: If `True`, bypass `is_complete()` pruning on the root
            task and all non-`ExternalTask` upstream tasks.
    """

    task_queue: str = "default"
    resource_manager_id: str | None = None
    fail_workflow_on_task_error: bool = True
    max_attempts: int = 1
    check_max_attempts: int = 3
    activity_timeout_seconds: int = 3600
    heartbeat_timeout_seconds: int = 30
    max_dynamic_waves: int = 100
    lease_renew_interval_seconds: float | None = 1200.0
    resource_acquire_timeout_seconds: int = 86400
    force: bool = False
    force_upstream: bool = False
    max_concurrent_tasks: int | None = 256


_HEALTH_MAX_HEADER_BYTES = 8192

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


def load_data_converter(spec: str) -> DataConverter:
    """Load a Temporal `DataConverter` from a `module.path:attr` import path.

    `attr` may be either a `DataConverter` instance or a zero-argument callable
    returning a `DataConverter`.

    Args:
        spec: Import path in `module.path:attr` format.

    Returns:
        The loaded `DataConverter` instance.

    Raises:
        ValueError: If `spec` is malformed.
        TypeError: If the resolved attribute is not a `DataConverter` (or a
            callable returning one).
    """
    cleaned = spec.strip()
    if ":" not in cleaned:
        raise ValueError(
            f"Invalid data converter {spec!r}. Expected 'module.path:attr'."
        )
    module_name, attr_name = cleaned.split(":", 1)
    module_name = module_name.strip()
    attr_name = attr_name.strip()
    if not module_name or not attr_name:
        raise ValueError(
            f"Invalid data converter {spec!r}. Expected 'module.path:attr'."
        )
    mod = importlib.import_module(module_name)
    obj: Any = getattr(mod, attr_name)
    if isinstance(obj, DataConverter):
        return obj
    if callable(obj):
        converter = obj()
        if isinstance(converter, DataConverter):
            return converter
        raise TypeError(
            f"Data converter factory {spec!r} returned {type(converter).__name__}, "
            "expected temporalio.converter.DataConverter."
        )
    raise TypeError(
        f"Data converter {spec!r} resolved to {type(obj).__name__}, "
        "expected temporalio.converter.DataConverter or a zero-arg factory."
    )


@contextlib.asynccontextmanager
async def running_worker_health_server(
    client: Client,
    *,
    host: str = "127.0.0.1",
    port: int = 8081,
    is_ready: Callable[[], bool] | None = None,
    not_ready_reason: Callable[[], str | None] | None = None,
) -> AsyncIterator[tuple[str, int]]:
    """Serve lightweight HTTP `/healthz` and `/readyz` endpoints for a worker.

    Uses Python's stdlib `asyncio.start_server` (zero extra dependencies).
    `/healthz` (and `/health`) returns `200 OK` while the process event loop is
    alive. `/readyz` (and `/ready`) returns `200 OK` when `is_ready()` is true
    and Temporal's `check_health()` succeeds within 2 seconds, or `503` while
    draining or disconnected.

    Yields:
        The bound `(host, port)` tuple (useful when `port=0` in tests).
    """

    async def _handle(
        reader: asyncio.StreamReader, writer: asyncio.StreamWriter
    ) -> None:
        try:
            try:
                raw_line = await asyncio.wait_for(reader.readline(), timeout=2.0)
            except TimeoutError:
                return
            if not raw_line:
                return
            # Drain remaining request headers (bounded) to avoid TCP RST on strict probes.
            header_bytes = len(raw_line)
            while header_bytes < _HEALTH_MAX_HEADER_BYTES:
                try:
                    hdr = await asyncio.wait_for(reader.readline(), timeout=1.0)
                except TimeoutError:
                    break
                if not hdr or hdr in (b"\r\n", b"\n"):
                    break
                header_bytes += len(hdr)
            parts = raw_line.decode("latin-1", errors="replace").strip().split()
            if len(parts) < 2:
                status_code, status_text, body = (
                    400,
                    "Bad Request",
                    {"error": "malformed_request"},
                )
            else:
                method, raw_path = parts[0].upper(), parts[1]
                path = raw_path.split("?", 1)[0]
                if method not in ("GET", "HEAD"):
                    status_code, status_text, body = (
                        405,
                        "Method Not Allowed",
                        {"error": "method_not_allowed"},
                    )
                elif path in ("/healthz", "/health"):
                    status_code, status_text, body = 200, "OK", {"status": "ok"}
                elif path in ("/readyz", "/ready"):
                    reason = (
                        not_ready_reason() if not_ready_reason is not None else None
                    )
                    if reason is not None or (is_ready is not None and not is_ready()):
                        status_code, status_text, body = (
                            503,
                            "Service Unavailable",
                            {
                                "status": "not_ready",
                                "reason": reason or "shutting_down",
                            },
                        )
                    else:
                        healthy = True
                        check = getattr(
                            getattr(client, "service_client", None),
                            "check_health",
                            None,
                        )
                        if callable(check):
                            try:
                                healthy = bool(
                                    await asyncio.wait_for(check(), timeout=2.0)
                                )
                            except Exception:
                                healthy = False
                        if healthy:
                            status_code, status_text, body = (
                                200,
                                "OK",
                                {"status": "ready"},
                            )
                        else:
                            status_code, status_text, body = (
                                503,
                                "Service Unavailable",
                                {
                                    "status": "not_ready",
                                    "reason": "temporal_unhealthy",
                                },
                            )
                else:
                    status_code, status_text, body = (
                        404,
                        "Not Found",
                        {"error": "not_found"},
                    )

            payload = json.dumps(body).encode("utf-8")
            head_only = len(parts) >= 1 and parts[0].upper() == "HEAD"
            header = (
                f"HTTP/1.1 {status_code} {status_text}\r\n"
                "Content-Type: application/json\r\n"
                f"Content-Length: {len(payload)}\r\n"
                "Connection: close\r\n"
                "\r\n"
            ).encode("ascii")
            writer.write(header if head_only else header + payload)
            await writer.drain()
        except Exception:
            pass
        finally:
            writer.close()
            with contextlib.suppress(Exception):
                await writer.wait_closed()

    server = await asyncio.start_server(_handle, host=host, port=port)
    bound_host = host
    bound_port = port
    if server.sockets:
        sockname = server.sockets[0].getsockname()
        bound_host = str(sockname[0])
        bound_port = int(sockname[1])
    try:
        yield bound_host, bound_port
    finally:
        server.close()
        await server.wait_closed()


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
    resolved_data_converter = data_converter
    if resolved_data_converter is None:
        env_dc = os.environ.get("GOOIGI_DATA_CONVERTER") or os.environ.get(
            "TEMPORAL_DATA_CONVERTER"
        )
        if env_dc:
            resolved_data_converter = load_data_converter(env_dc)
    if resolved_data_converter is not None:
        kwargs["data_converter"] = resolved_data_converter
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
    resolved_executor = activity_executor
    owned_executor: ThreadPoolExecutor | None = None
    default_pool_cap = min(32, (os.cpu_count() or 1) + 4)
    if resolved_executor is None and max_concurrent_activities is not None:
        headroom = max(4, min(32, max_concurrent_activities // 2))
        desired_workers = max_concurrent_activities + headroom
        if desired_workers > default_pool_cap:
            owned_executor = ThreadPoolExecutor(
                max_workers=desired_workers,
                thread_name_prefix=f"gooigi-{task_queue}-",
            )
            resolved_executor = owned_executor
    activities = GooigiActivities(
        client,
        heartbeat_interval_seconds=heartbeat_interval_seconds,
        activity_executor=resolved_executor,
        allowed_modules=allowed_modules,
    )
    workflows = (
        [DAGWorkflow, ResourceManagerWorkflow, BackfillWorkflow]
        if include_workflows
        else []
    )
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
            activities.notify_timeout,
            activities.await_existing_dag_workflow,
        ],
        "max_concurrent_activities": max_concurrent_activities,
        "max_concurrent_workflow_tasks": max_concurrent_workflow_tasks,
        "activity_executor": resolved_executor,
        "interceptors": list(interceptors),
    }
    if graceful_shutdown_timeout is not None:
        kwargs["graceful_shutdown_timeout"] = graceful_shutdown_timeout
    worker = Worker(client, **kwargs)
    worker._gooigi_activities = activities  # type: ignore[attr-defined]
    if owned_executor is not None:
        orig_shutdown = worker.shutdown

        async def _shutdown_with_executor() -> None:
            try:
                await orig_shutdown()
            finally:
                owned_executor.shutdown(wait=False, cancel_futures=True)

        worker.shutdown = _shutdown_with_executor  # type: ignore[method-assign]
    return worker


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
    options: RunOptions | None = None,
    workflow_id: str | None = None,
    deduplicate: bool = False,
    id_conflict_policy: WorkflowIDConflictPolicy | None = None,
    id_reuse_policy: WorkflowIDReusePolicy | None = None,
) -> ExecutionSummary:
    """Execute a `Task` DAG via `DAGWorkflow` and wait for its `ExecutionSummary`.

    Sets the `GooigiTaskFamily` keyword search attribute automatically when
    registered on the namespace. Configure task queue, resource manager, retries,
    timeouts, and `force` via `options=RunOptions(...)`.

    Args:
        client: Connected Temporal `Client`.
        task: Root `Task` instance to execute.
        options: Optional `RunOptions` policy bundle (defaults to `RunOptions()`).
        workflow_id: Explicit Temporal workflow ID. Auto-generated when `None`.
        deduplicate: If `True`, derive a deterministic workflow ID from
            `TaskSpec.task_id()` and attach to any already-running execution
            (`WorkflowIDConflictPolicy.USE_EXISTING`).
        id_conflict_policy: Override Temporal `WorkflowIDConflictPolicy`.
        id_reuse_policy: Override Temporal `WorkflowIDReusePolicy`.

    Returns:
        The completed `ExecutionSummary`.

    Raises:
        WorkflowFailureError: When `options.fail_workflow_on_task_error` is `True`
            and one or more tasks fail (use `extract_summary_from_error()` to inspect).
    """
    opts = options or RunOptions()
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
        resource_manager_id=opts.resource_manager_id,
        fail_workflow_on_task_error=opts.fail_workflow_on_task_error,
        max_attempts=opts.max_attempts,
        check_max_attempts=opts.check_max_attempts,
        activity_timeout_seconds=opts.activity_timeout_seconds,
        heartbeat_timeout_seconds=opts.heartbeat_timeout_seconds,
        max_dynamic_waves=opts.max_dynamic_waves,
        lease_renew_interval_seconds=opts.lease_renew_interval_seconds,
        resource_acquire_timeout_seconds=opts.resource_acquire_timeout_seconds,
        force=opts.force,
        force_upstream=opts.force_upstream,
        max_concurrent_tasks=opts.max_concurrent_tasks,
    )

    async def _execute(sa: TypedSearchAttributes | None) -> ExecutionSummary:
        kwargs = _dag_workflow_kwargs(
            dag_input,
            workflow_id=wf_id,
            task_queue=opts.task_queue,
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
    options: RunOptions | None = None,
    cron_expressions: Sequence[str] = (),
    interval: timedelta | None = None,
    time_zone_name: str | None = None,
    overlap_policy: ScheduleOverlapPolicy = ScheduleOverlapPolicy.SKIP,
    logical_date_param: str | None = None,
    logical_date_format: str = "date",
    workflow_id_prefix: str | None = None,
    paused: bool = False,
) -> ScheduleHandle:
    """Create a Temporal Schedule that runs a `Task` on a recurring cadence.

    Args:
        client: Connected Temporal `Client`.
        task: Root `Task` instance to schedule.
        schedule_id: Unique Temporal Schedule identifier.
        options: Optional `RunOptions` policy bundle (defaults to `RunOptions()`).
        cron_expressions: One or more cron strings (e.g. `["0 2 * * *"]`).
            Provide at least one of `cron_expressions` or `interval`.
        interval: Recurring interval (e.g. `timedelta(hours=1)`).
        time_zone_name: Optional IANA timezone name for cron evaluation (e.g.
            `"UTC"`, `"America/Los_Angeles"`).
        overlap_policy: Temporal `ScheduleOverlapPolicy` (default `SKIP` so a
            slow run does not overlap with the next fire).
        logical_date_param: Optional root parameter name (e.g. `"run_date"`)
            populated from each fire's `TemporalScheduledStartTime`.
        logical_date_format: `"date"` (`YYYY-MM-DD`) or `"datetime"` (ISO-8601)
            for `logical_date_param`.
        workflow_id_prefix: Prefix for workflow IDs started by this schedule.
        paused: If `True`, create the schedule in a paused state.

    Returns:
        A `temporalio.client.ScheduleHandle` for the created schedule.

    Raises:
        ValueError: If neither `cron_expressions` nor `interval` is provided.
    """
    if not cron_expressions and interval is None:
        raise ValueError("Provide at least one of 'cron_expressions' or 'interval'.")

    opts = options or RunOptions()
    spec = TaskSpec.from_task(task)
    wf_prefix = workflow_id_prefix or f"gooigi-sched-{spec.class_name}"
    dag_input = DAGRunInput(
        root=spec,
        resource_manager_id=opts.resource_manager_id,
        fail_workflow_on_task_error=opts.fail_workflow_on_task_error,
        max_attempts=opts.max_attempts,
        check_max_attempts=opts.check_max_attempts,
        activity_timeout_seconds=opts.activity_timeout_seconds,
        heartbeat_timeout_seconds=opts.heartbeat_timeout_seconds,
        max_dynamic_waves=opts.max_dynamic_waves,
        lease_renew_interval_seconds=opts.lease_renew_interval_seconds,
        resource_acquire_timeout_seconds=opts.resource_acquire_timeout_seconds,
        logical_date_param=logical_date_param,
        logical_date_format=logical_date_format,
        force=opts.force,
        force_upstream=opts.force_upstream,
        max_concurrent_tasks=opts.max_concurrent_tasks,
    )
    intervals = [ScheduleIntervalSpec(every=interval)] if interval is not None else []

    async def _create(sa: TypedSearchAttributes | None) -> ScheduleHandle:
        action_kwargs: dict[str, Any] = {
            "id": wf_prefix,
            "task_queue": opts.task_queue,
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
                time_zone_name=time_zone_name,
            ),
            policy=SchedulePolicy(overlap=overlap_policy),
        )
        return await client.create_schedule(schedule_id, schedule)

    handle = await _call_with_task_family_sa(client, spec, _create)
    if paused:
        await handle.pause(note="Created in paused state")
    return handle


async def start_backfill_workflow(
    client: Client,
    tasks: Sequence[Task],
    *,
    options: RunOptions | None = None,
    workflow_id: str | None = None,
    max_concurrency: int = 4,
    deduplicate: bool = False,
    workflow_id_prefix: str | None = None,
) -> WorkflowHandle[BackfillWorkflow, BackfillStatus]:
    """Start a durable :class:`BackfillWorkflow` without waiting for completion.

    If `options` is omitted, defaults to `RunOptions()` (`fail_workflow_on_task_error=True`
    so failed child partition DAGs appear as `FAILED` in Temporal while
    `BackfillWorkflow` isolates failures and completes sibling partitions).
    """
    if max_concurrency < 1:
        raise ValueError("max_concurrency must be >= 1")
    opts = options or RunOptions()
    specs = [TaskSpec.from_task(t) for t in tasks]
    wf_id = workflow_id or f"gooigi-backfill-{uuid.uuid4().hex[:8]}"
    resolved_prefix = (
        workflow_id_prefix
        if workflow_id_prefix is not None
        else ("gooigi-backfill" if deduplicate else wf_id)
    )
    bf_input = BackfillInput(
        tasks=specs,
        max_concurrency=max_concurrency,
        resource_manager_id=opts.resource_manager_id,
        fail_workflow_on_task_error=opts.fail_workflow_on_task_error,
        max_attempts=opts.max_attempts,
        check_max_attempts=opts.check_max_attempts,
        activity_timeout_seconds=opts.activity_timeout_seconds,
        heartbeat_timeout_seconds=opts.heartbeat_timeout_seconds,
        max_dynamic_waves=opts.max_dynamic_waves,
        lease_renew_interval_seconds=opts.lease_renew_interval_seconds,
        resource_acquire_timeout_seconds=opts.resource_acquire_timeout_seconds,
        deduplicate=deduplicate,
        workflow_id_prefix=resolved_prefix,
        force=opts.force,
        force_upstream=opts.force_upstream,
        max_concurrent_tasks=opts.max_concurrent_tasks,
    )
    return await client.start_workflow(
        BackfillWorkflow.run,
        bf_input,
        id=wf_id,
        task_queue=opts.task_queue,
        static_summary=f"Gooigi Backfill ({len(specs)} partitions, max={max_concurrency})",
    )


async def run_backfill(
    client: Client,
    tasks: Sequence[Task],
    *,
    options: RunOptions | None = None,
    workflow_id: str | None = None,
    max_concurrency: int = 4,
    deduplicate: bool = False,
    workflow_id_prefix: str | None = None,
) -> dict[str, ExecutionSummary]:
    """Execute a durable :class:`BackfillWorkflow` and wait for its results.

    Because execution runs server-side on Temporal, disconnecting the caller
    does not stop or corrupt the backfill. Use :func:`start_backfill_workflow`
    to fire and detach immediately.
    """
    handle = await start_backfill_workflow(
        client,
        tasks,
        options=options,
        workflow_id=workflow_id,
        max_concurrency=max_concurrency,
        deduplicate=deduplicate,
        workflow_id_prefix=workflow_id_prefix,
    )
    status: BackfillStatus = await handle.result()
    return status.results
