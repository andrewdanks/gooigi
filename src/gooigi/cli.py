"""CLI runner for executing Gooigi tasks, workers, and the Web UI."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import Callable
import contextlib
from datetime import UTC, date, datetime, timedelta
import importlib
import json
import logging
import math
import os
import signal
import sys

from temporalio.client import Client, ScheduleOverlapPolicy, WorkflowFailureError
from temporalio.service import RPCError
from temporalio.testing import WorkflowEnvironment

from gooigi import __version__
from gooigi._cli_ops import (
    build_backfills_parser,
    build_runs_parser,
    build_schedules_parser,
    run_backfills_cli,
    run_runs_cli,
    run_schedules_cli,
    should_use_color,
)
from gooigi.codec import (
    ensure_cwd_on_path as _ensure_cwd_on_path,
)
from gooigi.codec import (
    instantiate_task_from_cli_params,
    parse_task_spec_str,
)
from gooigi.models import ExecutionSummary
from gooigi.plan import aplan_task
from gooigi.resources import DEFAULT_RESOURCE_MANAGER_ID
from gooigi.spec import TaskSpec
from gooigi.task import Task
from gooigi.worker import (
    RunOptions,
    connect_client,
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    load_data_converter,
    run_task,
    running_worker_health_server,
    schedule_task,
    start_backfill_workflow,
)

_should_use_color = should_use_color

_CLI_HANDLED_ERRORS = (
    ImportError,
    AttributeError,
    TypeError,
    ValueError,
    PermissionError,
    OSError,
    RPCError,
    RuntimeError,
    json.JSONDecodeError,
)


class _JsonLogFormatter(logging.Formatter):
    """Structured single-line JSON log formatter for production workers."""

    def format(self, record: logging.LogRecord) -> str:
        payload: dict[str, object] = {
            "timestamp": datetime.fromtimestamp(record.created, tz=UTC).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        if record.exc_info:
            payload["exception"] = self.formatException(record.exc_info)
        if record.stack_info:
            payload["stack_info"] = self.formatStack(record.stack_info)
        return json.dumps(payload, separators=(",", ":"))


def _configure_worker_logging(log_level: str | None, log_format: str) -> None:
    if log_level is None and log_format != "json":
        return
    level = getattr(logging, log_level or "INFO", logging.INFO)
    if log_format == "json":
        handler = logging.StreamHandler()
        handler.setFormatter(_JsonLogFormatter())
        logging.basicConfig(level=level, handlers=[handler], force=True)
    else:
        logging.basicConfig(
            level=level,
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
            force=True,
        )


def _parse_host_port(value: str) -> tuple[str, int]:
    cleaned = value.strip()
    if cleaned.startswith("["):
        if "]:" not in cleaned:
            raise ValueError(
                f"Invalid address {value!r}. Expected '[host]:port' or 'host:port'."
            )
        host_part, port_str = cleaned[1:].rsplit("]:", 1)
    else:
        if ":" not in cleaned:
            raise ValueError(f"Invalid address {value!r}. Expected 'host:port'.")
        host_part, port_str = cleaned.rsplit(":", 1)
    host = host_part.strip() or "127.0.0.1"
    try:
        port = int(port_str.strip())
    except ValueError as err:
        raise ValueError(f"Invalid port in address {value!r}.") from err
    if not 1 <= port <= 65535:
        raise ValueError(f"Port must be between 1 and 65535, got {port}.")
    return host, port


def _add_connection_args(parser: argparse.ArgumentParser) -> None:
    parser.add_argument(
        "--target-host",
        default=None,
        help="Temporal server address (default: $TEMPORAL_ADDRESS or localhost:7233).",
    )
    parser.add_argument(
        "--namespace",
        default=None,
        help="Temporal namespace (default: $TEMPORAL_NAMESPACE or default).",
    )
    parser.add_argument(
        "--tls",
        action="store_true",
        default=None,
        help="Enable TLS when connecting to Temporal (auto-enabled with --api-key or TEMPORAL_TLS=1).",
    )
    parser.add_argument(
        "--api-key",
        default=None,
        help="Temporal Cloud API key (default: $TEMPORAL_API_KEY).",
    )
    parser.add_argument(
        "--tls-cert",
        default=None,
        help="Path to client TLS certificate PEM for mTLS.",
    )
    parser.add_argument(
        "--tls-key",
        default=None,
        help="Path to client TLS private key PEM for mTLS.",
    )
    parser.add_argument(
        "--tls-ca",
        default=None,
        help="Path to server root CA certificate PEM.",
    )
    parser.add_argument(
        "--data-converter",
        default=None,
        metavar="MODULE:ATTR",
        help=(
            "Custom Temporal DataConverter import path (e.g. 'my_pkg.codec:converter'). "
            "Defaults to $GOOIGI_DATA_CONVERTER or $TEMPORAL_DATA_CONVERTER."
        ),
    )


def _add_execution_args(
    parser: argparse.ArgumentParser,
    *,
    include_resource: bool = True,
    include_deduplicate: bool = True,
    fail_on_error_help: str = (
        "Complete the Temporal workflow even if tasks fail "
        "(returns summary instead of failing)."
    ),
) -> None:
    """Attach shared task-queue, resource, retry, timeout, and error-handling flags."""
    parser.add_argument(
        "--task-queue",
        default="default",
        help="Temporal task queue (default: default).",
    )
    if include_resource:
        parser.add_argument(
            "--resource",
            action="append",
            default=[],
            type=_parse_resource,
            metavar="NAME=CAPACITY",
            help="Configure global logical resource capacity (e.g. db=2). Repeatable.",
        )
        rm_help = (
            "Workflow ID for ResourceManagerWorkflow "
            f"(defaults to {DEFAULT_RESOURCE_MANAGER_ID!r} when --resource is passed)."
        )
    else:
        rm_help = "Workflow ID for ResourceManagerWorkflow."
    parser.add_argument("--resource-manager-id", default=None, help=rm_help)
    if include_deduplicate:
        parser.add_argument(
            "--deduplicate",
            action="store_true",
            help="Derive a deterministic workflow ID from task identity and attach to any already-running execution.",
        )
    parser.add_argument(
        "--max-attempts",
        type=int,
        default=1,
        help="Default maximum attempts for task run() activities (default: 1).",
    )
    parser.add_argument(
        "--timeout-seconds",
        type=int,
        default=3600,
        help="Default start-to-close timeout in seconds for task run() activities (default: 3600).",
    )
    parser.add_argument(
        "--no-fail-on-error",
        dest="fail_on_error",
        action="store_false",
        default=True,
        help=fail_on_error_help,
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Bypass is_complete() pruning on the root task so it re-runs even if its output exists.",
    )
    parser.add_argument(
        "--force-upstream",
        action="store_true",
        help="Bypass is_complete() pruning on the root task and all non-ExternalTask upstream tasks.",
    )


async def _connect_from_args(
    args: argparse.Namespace, *, enable_prometheus: bool = False
) -> Client:
    dc_spec = getattr(args, "data_converter", None)
    data_converter = load_data_converter(dc_spec) if dc_spec else None
    prom_addr = getattr(args, "prometheus_address", None) if enable_prometheus else ""
    return await connect_client(
        args.target_host,
        namespace=args.namespace,
        api_key=args.api_key,
        tls=args.tls,
        tls_client_cert=args.tls_cert,
        tls_client_key=args.tls_key,
        tls_server_root_ca=args.tls_ca,
        data_converter=data_converter,
        prometheus_bind_address=prom_addr,
    )


def _resolve_resource_manager_id(
    args: argparse.Namespace, resources_capacity: dict[str, int]
) -> str | None:
    if args.resource_manager_id is not None:
        return str(args.resource_manager_id)
    if resources_capacity:
        return DEFAULT_RESOURCE_MANAGER_ID
    return None


def _parse_task_spec(value: str) -> tuple[str, str]:
    """Validate and split a `module.path:ClassName` CLI task specifier."""
    try:
        return parse_task_spec_str(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(str(err)) from err


def _parse_param(item: str) -> tuple[str, str]:
    """Parse a single `KEY=VALUE` parameter as raw strings for annotation-aware decoding."""
    if "=" not in item:
        raise argparse.ArgumentTypeError(f"Expected KEY=VALUE format, got {item!r}")
    key, raw_val = item.split("=", 1)
    if not key:
        raise argparse.ArgumentTypeError(f"Parameter name cannot be empty in {item!r}")
    return key, raw_val


def _parse_resource(item: str) -> tuple[str, int]:
    """Parse a single `NAME=CAPACITY` resource limit with non-negative integer capacity."""
    if "=" not in item:
        raise argparse.ArgumentTypeError(f"Expected NAME=CAPACITY format, got {item!r}")
    key, raw_val = item.split("=", 1)
    if not key:
        raise argparse.ArgumentTypeError(f"Resource name cannot be empty in {item!r}")
    try:
        capacity = int(raw_val)
    except ValueError as err:
        raise argparse.ArgumentTypeError(
            f"Expected integer capacity for resource {key!r}, got {raw_val!r}"
        ) from err
    if capacity < 0:
        raise argparse.ArgumentTypeError(
            f"Resource capacity for {key!r} must be non-negative, got {capacity}"
        )
    return key, capacity


def _load_task_class(module_name: str, class_name: str) -> type[Task]:
    _ensure_cwd_on_path()
    mod = importlib.import_module(module_name)
    task_cls = getattr(mod, class_name)
    if not isinstance(task_cls, type) or not issubclass(task_cls, Task):
        raise SystemExit(f"{module_name}.{class_name} is not a Task subclass.")
    return task_cls


async def _run_cli(args: argparse.Namespace) -> ExecutionSummary:
    module_name, class_name = args.task
    task_cls = _load_task_class(module_name, class_name)
    try:
        task = instantiate_task_from_cli_params(task_cls, dict(args.param))
    except (TypeError, ValueError) as err:
        raise SystemExit(
            f"Invalid parameters for {module_name}.{class_name}: {err}"
        ) from err

    resources_capacity = dict(args.resource)
    rm_id = _resolve_resource_manager_id(args, resources_capacity)
    opts = RunOptions(
        task_queue=args.task_queue,
        resource_manager_id=rm_id,
        fail_workflow_on_task_error=args.fail_on_error,
        max_attempts=args.max_attempts,
        activity_timeout_seconds=args.timeout_seconds,
        force=args.force,
        force_upstream=args.force_upstream,
    )

    if args.local:
        async with (
            await WorkflowEnvironment.start_local() as env,
            create_worker(env.client, task_queue=args.task_queue),
        ):
            if resources_capacity and rm_id is not None:
                await ensure_resource_manager(
                    env.client,
                    resources_capacity,
                    workflow_id=rm_id,
                    task_queue=args.task_queue,
                )
            if args.ui:
                from gooigi.ui import running_ui_server

                async with running_ui_server(
                    env.client,
                    host=args.ui_host,
                    port=args.ui_port,
                    target_host="local-ephemeral",
                    read_only=args.ui_read_only,
                    allowed_modules=args.ui_allowed_modules,
                    allowed_hosts=args.ui_allowed_hosts,
                    unsafe_allow_all_modules=args.ui_unsafe_allow_all_modules,
                ) as ui_url:
                    print(f"Gooigi UI running at {ui_url}", flush=True)
                    summary: ExecutionSummary | None = None
                    try:
                        summary = await run_task(
                            env.client,
                            task,
                            options=opts,
                            workflow_id=args.workflow_id,
                            deduplicate=args.deduplicate,
                        )
                    except WorkflowFailureError as err:
                        summary = extract_summary_from_error(err)
                        if summary is None:
                            raise
                    print(
                        summary.format(
                            color=_should_use_color(),
                            verbose=bool(getattr(args, "verbose", False)),
                        ),
                        flush=True,
                    )
                    print(
                        f"Run finished. UI stays live at {ui_url} (press Ctrl+C to exit).",
                        flush=True,
                    )
                    with contextlib.suppress(KeyboardInterrupt, asyncio.CancelledError):
                        await asyncio.Event().wait()
                    return summary

            return await run_task(
                env.client,
                task,
                options=opts,
                workflow_id=args.workflow_id,
                deduplicate=args.deduplicate,
            )

    client = await _connect_from_args(args)
    if resources_capacity and rm_id is not None:
        await ensure_resource_manager(
            client,
            resources_capacity,
            workflow_id=rm_id,
            task_queue=args.task_queue,
            sync_capacity=True,
        )
    return await run_task(
        client,
        task,
        options=opts,
        workflow_id=args.workflow_id,
        deduplicate=args.deduplicate,
    )


async def _run_worker_cli(args: argparse.Namespace) -> None:
    _configure_worker_logging(args.log_level, args.log_format)
    _ensure_cwd_on_path(allow_cwd_import=not args.no_cwd_import)

    health_addr = args.health_address or os.environ.get("GOOIGI_WORKER_HEALTH_ADDRESS")
    health_bind = _parse_host_port(health_addr) if health_addr else None

    client = await _connect_from_args(args, enable_prometheus=True)

    resources_capacity = dict(args.resource)
    if resources_capacity:
        lease_ttl = (
            args.lease_ttl_seconds
            if args.lease_ttl_seconds is not None and args.lease_ttl_seconds > 0
            else None
        )
        await ensure_resource_manager(
            client,
            resources_capacity,
            workflow_id=args.resource_manager_id,
            task_queue=args.task_queue,
            sync_capacity=True,
            lease_ttl_seconds=lease_ttl,
        )

    shutdown_timeout = (
        timedelta(seconds=args.graceful_shutdown_seconds)
        if args.graceful_shutdown_seconds is not None
        else None
    )
    worker = create_worker(
        client,
        task_queue=args.task_queue,
        include_workflows=not args.no_workflows,
        max_concurrent_activities=args.max_concurrent_activities,
        max_concurrent_workflow_tasks=args.max_concurrent_workflow_tasks,
        graceful_shutdown_timeout=shutdown_timeout,
        allowed_modules=args.allowed_modules,
    )
    mode = "activities-only" if args.no_workflows else "workflows + activities"
    prom_addr = args.prometheus_address or os.environ.get("TEMPORAL_PROMETHEUS_ADDRESS")
    notes: list[str] = []
    if prom_addr:
        notes.append(f"Prometheus metrics on {prom_addr}")
    if health_bind:
        notes.append(f"health probes on {health_bind[0]}:{health_bind[1]}")
    notes_str = f" ({'; '.join(notes)})" if notes else ""
    print(
        f"Gooigi worker polling queue {args.task_queue!r} ({mode}) "
        f"on namespace {client.namespace!r}{notes_str}...",
        flush=True,
    )
    loop = asyncio.get_running_loop()
    shutdown_task: asyncio.Task[None] | None = None
    run_task_handle: asyncio.Task[None] | None = None
    registered_signals: list[signal.Signals] = []
    ready = True

    def _request_shutdown() -> None:
        nonlocal shutdown_task, ready
        ready = False
        if shutdown_task is None:
            shutdown_task = loop.create_task(worker.shutdown())
        elif run_task_handle is not None and not run_task_handle.done():
            # Second SIGINT/SIGTERM forces immediate exit if draining is hung.
            print("Force-cancelling worker shutdown...", file=sys.stderr, flush=True)
            run_task_handle.cancel()

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_shutdown)
            registered_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            pass

    try:
        async with contextlib.AsyncExitStack() as stack:
            if health_bind is not None:
                worker_activities = getattr(worker, "_gooigi_activities", None)

                def _not_ready_reason() -> str | None:
                    if not ready:
                        return "shutting_down"
                    if (
                        worker_activities is not None
                        and worker_activities.is_thread_pool_saturated()
                    ):
                        return "thread_pool_saturated"
                    return None

                await stack.enter_async_context(
                    running_worker_health_server(
                        client,
                        host=health_bind[0],
                        port=health_bind[1],
                        not_ready_reason=_not_ready_reason,
                    )
                )
            run_task_handle = asyncio.create_task(worker.run())
            with contextlib.suppress(KeyboardInterrupt, asyncio.CancelledError):
                await run_task_handle
    finally:
        ready = False
        for sig in registered_signals:
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.remove_signal_handler(sig)
        if shutdown_task is not None:
            with contextlib.suppress(Exception, asyncio.CancelledError):
                await shutdown_task


def build_worker_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi worker`."""
    parser = argparse.ArgumentParser(
        prog="gooigi worker",
        description="Run a Temporal worker polling for Gooigi workflows and activities.",
    )
    _add_connection_args(parser)
    parser.add_argument(
        "--task-queue",
        default="default",
        help="Temporal task queue to poll (default: default).",
    )
    parser.add_argument(
        "--no-workflows",
        action="store_true",
        help="Run as a specialized activity-only worker pool (no Workflow polling).",
    )
    parser.add_argument(
        "--max-concurrent-activities",
        type=int,
        default=None,
        help="Maximum concurrent activity executions on this worker process.",
    )
    parser.add_argument(
        "--max-concurrent-workflow-tasks",
        type=int,
        default=None,
        help="Maximum concurrent workflow task executions on this worker process.",
    )
    parser.add_argument(
        "--graceful-shutdown-seconds",
        type=float,
        default=None,
        help="Seconds to wait for in-flight activities to drain on SIGTERM/SIGINT.",
    )
    parser.add_argument(
        "--resource",
        action="append",
        default=[],
        type=_parse_resource,
        metavar="NAME=CAPACITY",
        help="Ensure ResourceManagerWorkflow with these capacities (e.g. db=2). Repeatable.",
    )
    parser.add_argument(
        "--resource-manager-id",
        default=DEFAULT_RESOURCE_MANAGER_ID,
        help=f"Workflow ID for ResourceManagerWorkflow (default: {DEFAULT_RESOURCE_MANAGER_ID}).",
    )
    parser.add_argument(
        "--lease-ttl-seconds",
        type=float,
        default=3600.0,
        help="TTL in seconds for resource leases so terminated workflows self-heal (default: 3600.0; <=0 disables).",
    )
    parser.add_argument(
        "--allowed-modules",
        action="append",
        default=None,
        metavar="PREFIX",
        help=(
            "Restrict Python module imports on this worker to module prefixes "
            "(e.g. 'my_company.pipelines'). Repeatable."
        ),
    )
    parser.add_argument(
        "--log-level",
        type=str.upper,
        choices=("DEBUG", "INFO", "WARNING", "ERROR", "CRITICAL"),
        default=None,
        help="Configure Python logging verbosity for this worker process.",
    )
    parser.add_argument(
        "--log-format",
        choices=("text", "json"),
        default="text",
        help="Log output format for this worker process (default: text).",
    )
    parser.add_argument(
        "--prometheus-address",
        default=None,
        metavar="HOST:PORT",
        help="Expose Temporal SDK Prometheus metrics on HOST:PORT (e.g. '0.0.0.0:9090').",
    )
    parser.add_argument(
        "--health-address",
        default=None,
        metavar="HOST:PORT",
        help=(
            "Expose lightweight HTTP /healthz and /readyz probes on HOST:PORT "
            "(e.g. '0.0.0.0:8081'; default: $GOOIGI_WORKER_HEALTH_ADDRESS)."
        ),
    )
    parser.add_argument(
        "--no-cwd-import",
        action="store_true",
        help=(
            "Do not append the current working directory to sys.path "
            "(also controlled by GOOIGI_NO_CWD_IMPORT=1)."
        ),
    )
    parser.add_argument(
        "--root-path",
        default="",
        help=(
            "ASGI root path prefix when serving behind a reverse-proxy subpath "
            "(e.g. '/gooigi')."
        ),
    )
    return parser


def build_ui_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi ui`."""
    parser = argparse.ArgumentParser(
        prog="gooigi ui",
        description="Launch the stateless Gooigi Web UI server.",
    )
    _add_connection_args(parser)
    parser.add_argument(
        "--host",
        default="127.0.0.1",
        help="Interface to bind the UI HTTP server to (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--port",
        type=int,
        default=8082,
        help="Port for the UI HTTP server (default: 8082).",
    )
    parser.add_argument(
        "--open",
        dest="open_browser",
        action="store_true",
        help="Open the Web UI in the default browser on startup.",
    )
    parser.add_argument(
        "--read-only",
        action="store_true",
        help="Disable mutating UI endpoints (cancel, rerun, trigger, capacity edits).",
    )
    parser.add_argument(
        "--allowed-modules",
        action="append",
        default=None,
        metavar="PREFIX",
        help=(
            "Restrict local Python imports in /api/tasks/inspect and /api/runs/trigger "
            "to module prefixes (e.g. 'my_company.pipelines'). Repeatable."
        ),
    )
    parser.add_argument(
        "--allowed-hosts",
        action="append",
        default=None,
        metavar="HOST",
        help=(
            "Allowed HTTP Host header values for DNS rebinding protection "
            "(repeatable, e.g. 'gooigi.internal')."
        ),
    )
    parser.add_argument(
        "--unsafe-allow-all-modules",
        action="store_true",
        help=(
            "Explicitly allow binding to a non-loopback interface without "
            "--read-only or --allowed-modules (unsafe without external auth)."
        ),
    )
    parser.add_argument(
        "--no-cwd-import",
        action="store_true",
        help=(
            "Do not append the current working directory to sys.path "
            "(also controlled by GOOIGI_NO_CWD_IMPORT=1)."
        ),
    )
    parser.add_argument(
        "--root-path",
        default="",
        help=(
            "ASGI root path prefix when serving behind a reverse-proxy subpath "
            "(e.g. '/gooigi')."
        ),
    )
    return parser


def build_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for the `gooigi` CLI."""
    parser = argparse.ArgumentParser(
        prog="gooigi",
        description=(
            "Run a Gooigi task and print the execution summary. "
            "Use `gooigi worker` to run a worker or `gooigi ui` to launch the Web UI."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    parser.add_argument(
        "task",
        type=_parse_task_spec,
        help="Task to run in 'module.path:ClassName' format.",
    )
    parser.add_argument(
        "--param",
        action="append",
        default=[],
        type=_parse_param,
        metavar="KEY=VALUE",
        help="Task parameter parsed using the task's dataclass field type (JSON for lists/dicts/bools). Repeatable.",
    )
    parser.add_argument(
        "--workflow-id",
        default=None,
        help="Explicit Temporal workflow ID for this DAG run (auto-generated when omitted).",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Run against an ephemeral local Temporal dev server + embedded worker.",
    )
    parser.add_argument(
        "--ui",
        action="store_true",
        help="With --local, launch the Web UI server and keep it open after completion.",
    )
    parser.add_argument(
        "--ui-host",
        default="127.0.0.1",
        help="Host for embedded --ui server (default: 127.0.0.1).",
    )
    parser.add_argument(
        "--ui-port",
        type=int,
        default=8082,
        help="Port for embedded --ui server (default: 8082).",
    )
    parser.add_argument(
        "--ui-read-only",
        action="store_true",
        help="Run the embedded --ui server in read-only mode.",
    )
    parser.add_argument(
        "--ui-allowed-modules",
        action="append",
        default=None,
        metavar="PREFIX",
        help="Restrict module imports in the embedded --ui server (repeatable).",
    )
    parser.add_argument(
        "--ui-allowed-hosts",
        action="append",
        default=None,
        metavar="HOST",
        help="Allowed HTTP Host header values for the embedded --ui server (repeatable).",
    )
    parser.add_argument(
        "--ui-unsafe-allow-all-modules",
        action="store_true",
        help="Explicitly allow binding embedded --ui to a non-loopback host without guards.",
    )
    parser.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Show all tasks in the execution summary without capping large sections.",
    )
    _add_connection_args(parser)
    _add_execution_args(parser)
    return parser


_OVERLAP_POLICIES: dict[str, ScheduleOverlapPolicy] = {
    "SKIP": ScheduleOverlapPolicy.SKIP,
    "BUFFER_ONE": ScheduleOverlapPolicy.BUFFER_ONE,
    "BUFFER_ALL": ScheduleOverlapPolicy.BUFFER_ALL,
    "CANCEL_OTHER": ScheduleOverlapPolicy.CANCEL_OTHER,
    "TERMINATE_OTHER": ScheduleOverlapPolicy.TERMINATE_OTHER,
    "ALLOW_ALL": ScheduleOverlapPolicy.ALLOW_ALL,
}


def _parse_iso_date_or_datetime(value: str) -> date | datetime:
    cleaned = value.strip()
    if "T" in cleaned or " " in cleaned:
        try:
            return datetime.fromisoformat(cleaned)
        except ValueError as err:
            raise argparse.ArgumentTypeError(
                f"Invalid ISO datetime {value!r}; expected YYYY-MM-DDTHH:MM:SS[Z|+00:00]."
            ) from err
    try:
        return date.fromisoformat(cleaned)
    except ValueError as err:
        raise argparse.ArgumentTypeError(
            f"Invalid ISO date/datetime {value!r}; expected YYYY-MM-DD or ISO-8601 timestamp."
        ) from err


def _resolve_backfill_step(args: argparse.Namespace) -> tuple[timedelta, bool]:
    """Return `(step_timedelta, is_subdaily)` from backfill CLI args."""
    if args.step_hours is not None:
        return timedelta(hours=args.step_hours), True
    if args.step_minutes is not None:
        return timedelta(minutes=args.step_minutes), True
    step_days = 1 if args.step_days is None else args.step_days
    return timedelta(days=step_days), False


def _generate_backfill_partitions(
    start: date | datetime,
    end: date | datetime,
    step: timedelta,
    *,
    as_datetime: bool,
) -> list[str]:
    """Generate formatted ISO-8601 partition strings for `[start, end]`."""
    cur: date | datetime
    end_val: date | datetime
    if as_datetime or isinstance(start, datetime) or isinstance(end, datetime):
        cur = (
            start
            if isinstance(start, datetime)
            else datetime(start.year, start.month, start.day, tzinfo=UTC)
        )
        end_val = (
            end
            if isinstance(end, datetime)
            else datetime(end.year, end.month, end.day, tzinfo=UTC)
        )
        # Ensure naive/aware compatibility when mixing inputs.
        if (cur.tzinfo is None) != (end_val.tzinfo is None):
            if cur.tzinfo is None:
                cur = cur.replace(tzinfo=UTC)
            else:
                end_val = end_val.replace(tzinfo=UTC)
    else:
        cur = start
        end_val = end

    if cur > end_val:
        raise ValueError("--start must be on or before --end.")

    values: list[str] = []
    while cur <= end_val:
        values.append(cur.isoformat())
        cur += step
    return values


async def _run_schedule_cli(args: argparse.Namespace) -> None:
    module_name, class_name = args.task
    task_cls = _load_task_class(module_name, class_name)
    try:
        task = instantiate_task_from_cli_params(task_cls, dict(args.param))
    except (TypeError, ValueError) as err:
        raise SystemExit(
            f"Invalid parameters for {module_name}.{class_name}: {err}"
        ) from err

    interval = (
        timedelta(seconds=args.interval_seconds)
        if args.interval_seconds is not None
        else None
    )
    opts = RunOptions(
        task_queue=args.task_queue,
        resource_manager_id=args.resource_manager_id,
        fail_workflow_on_task_error=args.fail_on_error,
        max_attempts=args.max_attempts,
        activity_timeout_seconds=args.timeout_seconds,
        force=args.force,
        force_upstream=args.force_upstream,
    )
    client = await _connect_from_args(args)
    await schedule_task(
        client,
        task,
        schedule_id=args.schedule_id,
        options=opts,
        cron_expressions=args.cron,
        interval=interval,
        time_zone_name=args.timezone,
        overlap_policy=_OVERLAP_POLICIES[args.overlap_policy],
        logical_date_param=args.logical_date_param,
        logical_date_format=args.logical_date_format,
        workflow_id_prefix=args.workflow_id_prefix,
        paused=args.paused,
    )
    spec = TaskSpec.from_task(task)
    state = " (paused)" if args.paused else ""
    tz_note = f" ({args.timezone})" if args.timezone else ""
    print(
        f"Created schedule {args.schedule_id!r}{state}{tz_note} for {spec.display_name()} "
        f"on queue {args.task_queue!r}.",
        flush=True,
    )


async def _run_backfill_cli(
    args: argparse.Namespace,
    *,
    partition_values: list[str] | None = None,
) -> tuple[str | None, dict[str, ExecutionSummary] | None, dict[str, str], bool]:
    module_name, class_name = args.task
    task_cls = _load_task_class(module_name, class_name)
    base_params = dict(args.param)

    if partition_values is None:
        step, is_subdaily = _resolve_backfill_step(args)
        partition_values = _generate_backfill_partitions(
            args.start, args.end, step, as_datetime=is_subdaily
        )

    tasks: list[Task] = []
    display_names: dict[str, str] = {}
    for pval in partition_values:
        partition_params = dict(base_params)
        partition_params[args.date_param] = pval
        try:
            inst = instantiate_task_from_cli_params(task_cls, partition_params)
        except (TypeError, ValueError) as err:
            raise SystemExit(
                f"Invalid parameters for {module_name}.{class_name} "
                f"({args.date_param}={pval}): {err}"
            ) from err
        spec = TaskSpec.from_task(inst)
        display_names[spec.task_id()] = f"{class_name}({args.date_param}={pval})"
        tasks.append(inst)

    resources_capacity = dict(args.resource)
    rm_id = _resolve_resource_manager_id(args, resources_capacity)
    opts = RunOptions(
        task_queue=args.task_queue,
        resource_manager_id=rm_id,
        fail_workflow_on_task_error=args.fail_on_error,
        max_attempts=args.max_attempts,
        activity_timeout_seconds=args.timeout_seconds,
        force=args.force,
        force_upstream=args.force_upstream,
    )

    if args.local:
        async with (
            await WorkflowEnvironment.start_local() as env,
            create_worker(env.client, task_queue=args.task_queue),
        ):
            if resources_capacity and rm_id is not None:
                await ensure_resource_manager(
                    env.client,
                    resources_capacity,
                    workflow_id=rm_id,
                    task_queue=args.task_queue,
                )
            handle = await start_backfill_workflow(
                env.client,
                tasks,
                options=opts,
                workflow_id=args.workflow_id,
                max_concurrency=args.max_concurrency,
                deduplicate=args.deduplicate,
            )
            status = await handle.result()
            return handle.id, status.results, display_names, False

    client = await _connect_from_args(args)
    if resources_capacity and rm_id is not None:
        await ensure_resource_manager(
            client,
            resources_capacity,
            workflow_id=rm_id,
            task_queue=args.task_queue,
            sync_capacity=True,
        )
    handle = await start_backfill_workflow(
        client,
        tasks,
        options=opts,
        workflow_id=args.workflow_id,
        max_concurrency=args.max_concurrency,
        deduplicate=args.deduplicate,
    )
    print(
        f"Started durable backfill {handle.id!r} ({len(tasks)} partitions, "
        f"max_concurrency={args.max_concurrency}).",
        flush=True,
    )
    if args.detach:
        return handle.id, None, display_names, False
    try:
        status = await handle.result()
    except (KeyboardInterrupt, asyncio.CancelledError):
        print(
            f"\nDetached from backfill {handle.id!r} (still running on Temporal).\n"
            f"  Inspect: gooigi backfills inspect {handle.id}\n"
            f"  Cancel:  gooigi backfills cancel {handle.id}",
            flush=True,
        )
        return handle.id, None, display_names, True
    return handle.id, status.results, display_names, False


def build_schedule_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi schedule`."""
    parser = argparse.ArgumentParser(
        prog="gooigi schedule",
        description="Create a Temporal Schedule for a recurring Gooigi task.",
    )
    parser.add_argument(
        "task",
        type=_parse_task_spec,
        help="Task to schedule in 'module.path:ClassName' format.",
    )
    parser.add_argument(
        "--schedule-id",
        required=True,
        help="Unique Temporal Schedule ID (e.g. 'daily-rollup-utc').",
    )
    parser.add_argument(
        "--cron",
        action="append",
        default=[],
        metavar="EXPR",
        help="Cron expression (e.g. '0 6 * * *'). Repeatable.",
    )
    parser.add_argument(
        "--interval-seconds",
        type=float,
        default=None,
        help="Recurring interval in seconds (alternative or complement to --cron).",
    )
    parser.add_argument(
        "--timezone",
        default=None,
        metavar="IANA_TZ",
        help="IANA timezone name for cron evaluation (e.g. 'UTC', 'America/Los_Angeles').",
    )
    parser.add_argument(
        "--overlap-policy",
        choices=sorted(_OVERLAP_POLICIES),
        default="SKIP",
        help="Temporal schedule overlap policy (default: SKIP).",
    )
    parser.add_argument(
        "--logical-date-param",
        default=None,
        help="Root task parameter name to populate with each fire's scheduled timestamp.",
    )
    parser.add_argument(
        "--logical-date-format",
        choices=("date", "datetime"),
        default="date",
        help="Format for --logical-date-param ('date' for YYYY-MM-DD or 'datetime' for ISO-8601).",
    )
    parser.add_argument(
        "--workflow-id-prefix",
        default=None,
        help="Prefix for workflow IDs started by this schedule.",
    )
    parser.add_argument(
        "--paused",
        action="store_true",
        help="Create the schedule in a paused state.",
    )
    parser.add_argument(
        "--param",
        action="append",
        default=[],
        type=_parse_param,
        metavar="KEY=VALUE",
        help="Task parameter parsed using the task's dataclass field type. Repeatable.",
    )
    _add_connection_args(parser)
    _add_execution_args(
        parser,
        include_resource=False,
        include_deduplicate=False,
        fail_on_error_help="Complete scheduled workflows even if tasks fail.",
    )
    return parser


def build_backfill_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi backfill`."""
    parser = argparse.ArgumentParser(
        prog="gooigi backfill",
        description=(
            "Run a durable, bounded-concurrency date/datetime backfill via BackfillWorkflow."
        ),
    )
    parser.add_argument(
        "task",
        type=_parse_task_spec,
        help="Task to backfill in 'module.path:ClassName' format.",
    )
    parser.add_argument(
        "--date-param",
        required=True,
        help="Name of the task's date/datetime parameter (e.g. 'date' or 'hour').",
    )
    parser.add_argument(
        "--start",
        required=True,
        type=_parse_iso_date_or_datetime,
        metavar="ISO_DATE_OR_DT",
        help="Inclusive start date (YYYY-MM-DD) or ISO-8601 datetime.",
    )
    parser.add_argument(
        "--end",
        required=True,
        type=_parse_iso_date_or_datetime,
        metavar="ISO_DATE_OR_DT",
        help="Inclusive end date (YYYY-MM-DD) or ISO-8601 datetime.",
    )
    step_group = parser.add_mutually_exclusive_group()
    step_group.add_argument(
        "--step-days",
        type=int,
        default=None,
        help="Days between backfill partitions (default: 1).",
    )
    step_group.add_argument(
        "--step-hours",
        type=float,
        default=None,
        help="Hours between backfill partitions (enables sub-daily datetime partitions).",
    )
    step_group.add_argument(
        "--step-minutes",
        type=float,
        default=None,
        help="Minutes between backfill partitions (enables sub-daily datetime partitions).",
    )
    parser.add_argument(
        "--max-concurrency",
        type=int,
        default=4,
        help="Maximum concurrent DAG workflows during backfill (default: 4).",
    )
    parser.add_argument(
        "--param",
        action="append",
        default=[],
        type=_parse_param,
        metavar="KEY=VALUE",
        help="Additional constant task parameter(s). Repeatable.",
    )
    parser.add_argument(
        "--workflow-id",
        default=None,
        help="Explicit workflow ID for the BackfillWorkflow execution.",
    )
    parser.add_argument(
        "--detach",
        action="store_true",
        help="Start the durable BackfillWorkflow and exit immediately without waiting.",
    )
    parser.add_argument(
        "--local",
        action="store_true",
        help="Run against an ephemeral local Temporal dev server + embedded worker.",
    )
    _add_connection_args(parser)
    _add_execution_args(
        parser,
        fail_on_error_help="Complete individual partition workflows even if tasks fail.",
    )
    return parser


def build_plan_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi plan`."""
    parser = argparse.ArgumentParser(
        prog="gooigi plan",
        description=(
            "Dry-run a Gooigi task DAG locally (no Temporal required) to inspect "
            "which tasks would run vs be pruned as ALREADY_DONE."
        ),
    )
    parser.add_argument(
        "task",
        type=_parse_task_spec,
        help="Task to plan in 'module.path:ClassName' format.",
    )
    parser.add_argument(
        "--param",
        action="append",
        default=[],
        type=_parse_param,
        metavar="KEY=VALUE",
        help="Task parameter parsed using the task's dataclass field type. Repeatable.",
    )
    parser.add_argument(
        "--force",
        action="store_true",
        help="Plan with root task complete() pruning bypassed.",
    )
    parser.add_argument(
        "--force-upstream",
        action="store_true",
        help="Plan with complete() pruning bypassed on root and all non-ExternalTask upstream tasks.",
    )
    parser.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output the execution plan as JSON.",
    )
    parser.add_argument(
        "--no-cwd-import",
        action="store_true",
        help="Do not append the current working directory to sys.path.",
    )
    return parser


def build_root_parser() -> argparse.ArgumentParser:
    """Build the top-level parser exposing all Gooigi CLI commands."""
    parser = argparse.ArgumentParser(
        prog="gooigi",
        description=(
            "Run Gooigi tasks, workers, schedules, backfills, or the stateless Web UI. "
            "Shorthand: `gooigi module.path:ClassName --param KEY=VALUE`."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {__version__}",
    )
    sub = parser.add_subparsers(dest="command", metavar="COMMAND")
    sub.add_parser("run", help="Run a Gooigi task (also the default command).")
    sub.add_parser(
        "plan",
        help="Dry-run a task DAG locally and show which tasks would run vs skip.",
    )
    sub.add_parser("worker", help="Run a Temporal worker polling for Gooigi tasks.")
    sub.add_parser("ui", help="Launch the stateless Gooigi Web UI server.")
    sub.add_parser("runs", help="Inspect, cancel, and re-run DAG workflows.")
    sub.add_parser(
        "backfills", help="List, inspect, and cancel durable BackfillWorkflow runs."
    )
    sub.add_parser(
        "schedule", help="Create a Temporal Schedule for a recurring Gooigi task."
    )
    sub.add_parser(
        "schedules",
        help="List, pause, unpause, trigger, and delete Temporal Schedules.",
    )
    sub.add_parser(
        "backfill", help="Run a durable bounded-concurrency date/datetime backfill."
    )
    return parser


def _validate_execution_args(
    parser: argparse.ArgumentParser, args: argparse.Namespace
) -> None:
    if args.max_attempts < 1:
        parser.error("--max-attempts must be >= 1.")
    if args.timeout_seconds < 1:
        parser.error("--timeout-seconds must be >= 1.")


def _cmd_plan(argv: list[str]) -> int:
    plan_args = build_plan_parser().parse_args(argv)
    module_name, class_name = plan_args.task
    _ensure_cwd_on_path(allow_cwd_import=not plan_args.no_cwd_import)
    try:
        task_cls = _load_task_class(module_name, class_name)
        try:
            task = instantiate_task_from_cli_params(task_cls, dict(plan_args.param))
        except (TypeError, ValueError) as err:
            raise SystemExit(
                f"Invalid parameters for {module_name}.{class_name}: {err}"
            ) from err
        plan = asyncio.run(
            aplan_task(
                task,
                force=plan_args.force,
                force_upstream=plan_args.force_upstream,
            )
        )
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130

    if plan_args.as_json:
        print(json.dumps(plan.to_dict(), indent=2))
    else:
        print(plan.format(color=_should_use_color()))
    return 0


def _cmd_worker(argv: list[str]) -> int:
    worker_parser = build_worker_parser()
    worker_args = worker_parser.parse_args(argv)
    if (
        worker_args.max_concurrent_activities is not None
        and worker_args.max_concurrent_activities < 1
    ):
        worker_parser.error("--max-concurrent-activities must be >= 1.")
    if (
        worker_args.max_concurrent_workflow_tasks is not None
        and worker_args.max_concurrent_workflow_tasks < 1
    ):
        worker_parser.error("--max-concurrent-workflow-tasks must be >= 1.")
    if worker_args.graceful_shutdown_seconds is not None and (
        not math.isfinite(worker_args.graceful_shutdown_seconds)
        or worker_args.graceful_shutdown_seconds < 0
    ):
        worker_parser.error(
            "--graceful-shutdown-seconds must be a non-negative number."
        )
    if worker_args.lease_ttl_seconds is not None and not math.isfinite(
        worker_args.lease_ttl_seconds
    ):
        worker_parser.error("--lease-ttl-seconds must be a finite number.")
    try:
        asyncio.run(_run_worker_cli(worker_args))
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


def _cmd_ui(argv: list[str]) -> int:
    ui_parser = build_ui_parser()
    ui_args = ui_parser.parse_args(argv)
    if not 1 <= ui_args.port <= 65535:
        ui_parser.error("--port must be between 1 and 65535.")
    try:
        from gooigi.ui import run_ui_server
    except ImportError as err:
        print(str(err), file=sys.stderr)
        return 1
    try:
        run_ui_server(
            target_host=ui_args.target_host,
            namespace=ui_args.namespace,
            api_key=ui_args.api_key,
            tls=ui_args.tls,
            tls_client_cert=ui_args.tls_cert,
            tls_client_key=ui_args.tls_key,
            tls_server_root_ca=ui_args.tls_ca,
            data_converter=ui_args.data_converter,
            host=ui_args.host,
            port=ui_args.port,
            open_browser=ui_args.open_browser,
            read_only=ui_args.read_only,
            allowed_modules=ui_args.allowed_modules,
            allowed_hosts=ui_args.allowed_hosts,
            unsafe_allow_all_modules=ui_args.unsafe_allow_all_modules,
            allow_cwd_import=not ui_args.no_cwd_import,
            root_path=ui_args.root_path,
        )
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


def _cmd_runs(argv: list[str]) -> int:
    runs_args = build_runs_parser(_add_connection_args).parse_args(argv)

    async def _exec() -> int:
        client = await _connect_from_args(runs_args)
        return await run_runs_cli(runs_args, client)

    try:
        return asyncio.run(_exec())
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


def _cmd_backfills(argv: list[str]) -> int:
    bfs_args = build_backfills_parser(_add_connection_args).parse_args(argv)

    async def _exec() -> int:
        client = await _connect_from_args(bfs_args)
        return await run_backfills_cli(bfs_args, client)

    try:
        return asyncio.run(_exec())
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


def _cmd_schedules(argv: list[str]) -> int:
    scheds_args = build_schedules_parser(_add_connection_args).parse_args(argv)

    async def _exec() -> int:
        client = await _connect_from_args(scheds_args)
        return await run_schedules_cli(scheds_args, client)

    try:
        return asyncio.run(_exec())
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130


def _cmd_schedule(argv: list[str]) -> int:
    sched_parser = build_schedule_parser()
    sched_args = sched_parser.parse_args(argv)
    _validate_execution_args(sched_parser, sched_args)
    if not sched_args.cron and sched_args.interval_seconds is None:
        sched_parser.error("Provide at least one of --cron or --interval-seconds.")
    if sched_args.interval_seconds is not None and (
        not math.isfinite(sched_args.interval_seconds)
        or sched_args.interval_seconds <= 0
    ):
        sched_parser.error("--interval-seconds must be a finite number > 0.")
    try:
        asyncio.run(_run_schedule_cli(sched_args))
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    return 0


def _cmd_backfill(argv: list[str]) -> int:
    bf_parser = build_backfill_parser()
    bf_args = bf_parser.parse_args(argv)
    _validate_execution_args(bf_parser, bf_args)
    if bf_args.step_days is not None and bf_args.step_days < 1:
        bf_parser.error("--step-days must be >= 1.")
    if bf_args.step_hours is not None and (
        not math.isfinite(bf_args.step_hours) or bf_args.step_hours <= 0
    ):
        bf_parser.error("--step-hours must be a finite number > 0.")
    if bf_args.step_minutes is not None and (
        not math.isfinite(bf_args.step_minutes) or bf_args.step_minutes <= 0
    ):
        bf_parser.error("--step-minutes must be a finite number > 0.")
    if bf_args.max_concurrency < 1:
        bf_parser.error("--max-concurrency must be >= 1.")
    if bf_args.detach and bf_args.local:
        bf_parser.error("--detach cannot be used with --local.")
    step, is_subdaily = _resolve_backfill_step(bf_args)
    try:
        partition_values = _generate_backfill_partitions(
            bf_args.start, bf_args.end, step, as_datetime=is_subdaily
        )
    except (ValueError, OverflowError) as err:
        bf_parser.error(str(err))
    try:
        bf_id, summaries, display_names, interrupted = asyncio.run(
            _run_backfill_cli(bf_args, partition_values=partition_values)
        )
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except WorkflowFailureError as err:
        print(f"Backfill failed: {err.cause or err}", file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    if interrupted:
        return 130
    if summaries is None:
        if bf_args.detach and bf_id is not None:
            print(
                f"Backfill running in background: {bf_id}\n"
                f"  Inspect: gooigi backfills inspect {bf_id}\n"
                f"  Cancel:  gooigi backfills cancel {bf_id}"
            )
        return 0
    total = len(summaries)
    failed_ids = [tid for tid, s in summaries.items() if s.has_failures()]
    print(f"Backfill complete: {total - len(failed_ids)}/{total} partitions succeeded.")
    for tid in failed_ids:
        label = display_names.get(tid, tid)
        errors = [o.error for o in summaries[tid].outcomes.values() if o.error]
        detail = f": {errors[0]}" if errors else ""
        print(f"  FAILED: {label}{detail}")
    return 1 if failed_ids else 0


def _cmd_run(argv: list[str]) -> int:
    parser = build_parser()
    args = parser.parse_args(argv)
    _validate_execution_args(parser, args)
    if not 1 <= args.ui_port <= 65535:
        parser.error("--ui-port must be between 1 and 65535.")
    if args.ui and not args.local:
        parser.error("--ui requires --local (or run `gooigi ui` standalone).")
    use_color = _should_use_color()
    verbose = bool(getattr(args, "verbose", False))
    try:
        summary = asyncio.run(_run_cli(args))
    except _CLI_HANDLED_ERRORS as err:
        print(str(err), file=sys.stderr)
        return 1
    except KeyboardInterrupt:
        return 130
    except WorkflowFailureError as err:
        err_summary = extract_summary_from_error(err)
        if err_summary is not None:
            print(err_summary.format(color=use_color, verbose=verbose))
            return 1
        print(f"Workflow failed: {err.cause or err}", file=sys.stderr)
        return 1
    if not args.ui:
        print(summary.format(color=use_color, verbose=verbose))
    return 1 if summary.has_failures() else 0


_COMMAND_HANDLERS: dict[str, Callable[[list[str]], int]] = {
    "run": _cmd_run,
    "plan": _cmd_plan,
    "worker": _cmd_worker,
    "ui": _cmd_ui,
    "runs": _cmd_runs,
    "backfills": _cmd_backfills,
    "schedules": _cmd_schedules,
    "schedule": _cmd_schedule,
    "backfill": _cmd_backfill,
}


def main(argv: list[str] | None = None) -> int:
    """Entry point for the `gooigi` CLI."""
    raw_argv = list(sys.argv[1:] if argv is None else argv)

    if not raw_argv:
        build_root_parser().print_help()
        return 2

    if raw_argv[0] in ("-h", "--help", "--version"):
        build_root_parser().parse_args(raw_argv)
        return 0

    handler = _COMMAND_HANDLERS.get(raw_argv[0])
    if handler is not None:
        return handler(raw_argv[1:])

    return _cmd_run(raw_argv)


if __name__ == "__main__":
    sys.exit(main())
