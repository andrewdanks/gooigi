"""CLI runner for executing Gooigi tasks, workers, and the Web UI."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
from datetime import date, timedelta
import importlib
import logging
import os
import signal
import sys

from temporalio.client import Client, ScheduleOverlapPolicy, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from gooigi import __version__
from gooigi.codec import instantiate_task_from_cli_params, parse_task_spec_str
from gooigi.models import ExecutionSummary
from gooigi.resources import DEFAULT_RESOURCE_MANAGER_ID
from gooigi.spec import TaskSpec
from gooigi.task import Task
from gooigi.worker import (
    connect_client,
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    run_backfill,
    run_task,
    schedule_task,
)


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


async def _connect_from_args(args: argparse.Namespace) -> Client:
    return await connect_client(
        args.target_host,
        namespace=args.namespace,
        api_key=args.api_key,
        tls=args.tls,
        tls_client_cert=args.tls_cert,
        tls_client_key=args.tls_key,
        tls_server_root_ca=args.tls_ca,
        prometheus_bind_address=getattr(args, "prometheus_address", None),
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
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)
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
                            task_queue=args.task_queue,
                            deduplicate=args.deduplicate,
                            resource_manager_id=rm_id,
                            fail_workflow_on_task_error=args.fail_on_error,
                            max_attempts=args.max_attempts,
                            activity_timeout_seconds=args.timeout_seconds,
                        )
                    except WorkflowFailureError as err:
                        summary = extract_summary_from_error(err)
                        if summary is None:
                            raise
                    print(summary.format_ascii(), flush=True)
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
                task_queue=args.task_queue,
                deduplicate=args.deduplicate,
                resource_manager_id=rm_id,
                fail_workflow_on_task_error=args.fail_on_error,
                max_attempts=args.max_attempts,
                activity_timeout_seconds=args.timeout_seconds,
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
        task_queue=args.task_queue,
        deduplicate=args.deduplicate,
        resource_manager_id=rm_id,
        fail_workflow_on_task_error=args.fail_on_error,
        max_attempts=args.max_attempts,
        activity_timeout_seconds=args.timeout_seconds,
    )


async def _run_worker_cli(args: argparse.Namespace) -> None:
    if args.log_level:
        logging.basicConfig(
            level=getattr(logging, args.log_level, logging.INFO),
            format="%(asctime)s %(levelname)s %(name)s: %(message)s",
        )
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)

    client = await _connect_from_args(args)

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
    metrics_note = f" (Prometheus metrics on {prom_addr})" if prom_addr else ""
    print(
        f"Gooigi worker polling queue {args.task_queue!r} ({mode}) "
        f"on namespace {client.namespace!r}{metrics_note}...",
        flush=True,
    )
    loop = asyncio.get_running_loop()
    shutdown_task: asyncio.Task[None] | None = None
    registered_signals: list[signal.Signals] = []

    def _request_shutdown() -> None:
        nonlocal shutdown_task
        if shutdown_task is None:
            shutdown_task = loop.create_task(worker.shutdown())

    for sig in (signal.SIGTERM, signal.SIGINT):
        try:
            loop.add_signal_handler(sig, _request_shutdown)
            registered_signals.append(sig)
        except (NotImplementedError, RuntimeError):
            pass

    try:
        with contextlib.suppress(KeyboardInterrupt, asyncio.CancelledError):
            await worker.run()
    finally:
        for sig in registered_signals:
            with contextlib.suppress(NotImplementedError, RuntimeError):
                loop.remove_signal_handler(sig)
        if shutdown_task is not None:
            with contextlib.suppress(asyncio.CancelledError):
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
        "--prometheus-address",
        default=None,
        metavar="HOST:PORT",
        help="Expose Temporal SDK Prometheus metrics on HOST:PORT (e.g. '0.0.0.0:9090').",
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


def _parse_iso_date(value: str) -> date:
    try:
        return date.fromisoformat(value)
    except ValueError as err:
        raise argparse.ArgumentTypeError(
            f"Invalid ISO date {value!r}; expected YYYY-MM-DD."
        ) from err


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
    client = await _connect_from_args(args)
    await schedule_task(
        client,
        task,
        schedule_id=args.schedule_id,
        cron_expressions=args.cron,
        interval=interval,
        overlap_policy=_OVERLAP_POLICIES[args.overlap_policy],
        logical_date_param=args.logical_date_param,
        logical_date_format=args.logical_date_format,
        task_queue=args.task_queue,
        workflow_id_prefix=args.workflow_id_prefix,
        resource_manager_id=args.resource_manager_id,
        fail_workflow_on_task_error=args.fail_on_error,
        max_attempts=args.max_attempts,
        activity_timeout_seconds=args.timeout_seconds,
        paused=args.paused,
    )
    spec = TaskSpec.from_task(task)
    state = " (paused)" if args.paused else ""
    print(
        f"Created schedule {args.schedule_id!r}{state} for {spec.display_name()} "
        f"on queue {args.task_queue!r}.",
        flush=True,
    )


async def _run_backfill_cli(
    args: argparse.Namespace,
) -> tuple[dict[str, ExecutionSummary], dict[str, str]]:
    module_name, class_name = args.task
    task_cls = _load_task_class(module_name, class_name)
    base_params = dict(args.param)

    tasks: list[Task] = []
    display_names: dict[str, str] = {}
    cur: date = args.start
    step = timedelta(days=args.step_days)
    while cur <= args.end:
        partition_params = dict(base_params)
        partition_params[args.date_param] = cur.isoformat()
        try:
            inst = instantiate_task_from_cli_params(task_cls, partition_params)
        except (TypeError, ValueError) as err:
            raise SystemExit(
                f"Invalid parameters for {module_name}.{class_name} "
                f"({args.date_param}={cur.isoformat()}): {err}"
            ) from err
        spec = TaskSpec.from_task(inst)
        display_names[spec.task_id()] = (
            f"{class_name}({args.date_param}={cur.isoformat()})"
        )
        tasks.append(inst)
        cur += step

    resources_capacity = dict(args.resource)
    rm_id = _resolve_resource_manager_id(args, resources_capacity)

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
            summaries = await run_backfill(
                env.client,
                tasks,
                max_concurrency=args.max_concurrency,
                task_queue=args.task_queue,
                deduplicate=args.deduplicate,
                resource_manager_id=rm_id,
                fail_workflow_on_task_error=args.fail_on_error,
                max_attempts=args.max_attempts,
                activity_timeout_seconds=args.timeout_seconds,
            )
            return summaries, display_names

    client = await _connect_from_args(args)
    if resources_capacity and rm_id is not None:
        await ensure_resource_manager(
            client,
            resources_capacity,
            workflow_id=rm_id,
            task_queue=args.task_queue,
            sync_capacity=True,
        )
    summaries = await run_backfill(
        client,
        tasks,
        max_concurrency=args.max_concurrency,
        task_queue=args.task_queue,
        deduplicate=args.deduplicate,
        resource_manager_id=rm_id,
        fail_workflow_on_task_error=args.fail_on_error,
        max_attempts=args.max_attempts,
        activity_timeout_seconds=args.timeout_seconds,
    )
    return summaries, display_names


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
        description="Run a bounded-concurrency date-range backfill for a Gooigi task.",
    )
    parser.add_argument(
        "task",
        type=_parse_task_spec,
        help="Task to backfill in 'module.path:ClassName' format.",
    )
    parser.add_argument(
        "--date-param",
        required=True,
        help="Name of the task's date parameter (e.g. 'date' or 'game_date').",
    )
    parser.add_argument(
        "--start",
        required=True,
        type=_parse_iso_date,
        metavar="YYYY-MM-DD",
        help="Inclusive start date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--end",
        required=True,
        type=_parse_iso_date,
        metavar="YYYY-MM-DD",
        help="Inclusive end date (YYYY-MM-DD).",
    )
    parser.add_argument(
        "--step-days",
        type=int,
        default=1,
        help="Days between backfill partitions (default: 1).",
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


def build_root_parser() -> argparse.ArgumentParser:
    """Build the top-level parser exposing `run`, `worker`, `ui`, `schedule`, and `backfill`."""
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
    sub.add_parser("worker", help="Run a Temporal worker polling for Gooigi tasks.")
    sub.add_parser("ui", help="Launch the stateless Gooigi Web UI server.")
    sub.add_parser(
        "schedule", help="Create a Temporal Schedule for a recurring Gooigi task."
    )
    sub.add_parser("backfill", help="Run a bounded-concurrency date-range backfill.")
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point for the `gooigi` CLI."""
    raw_argv = list(sys.argv[1:] if argv is None else argv)

    if not raw_argv or raw_argv[0] in ("-h", "--help", "--version"):
        build_root_parser().parse_args(raw_argv)
        return 0

    if raw_argv[0] == "worker":
        worker_args = build_worker_parser().parse_args(raw_argv[1:])
        asyncio.run(_run_worker_cli(worker_args))
        return 0

    if raw_argv[0] == "ui":
        ui_args = build_ui_parser().parse_args(raw_argv[1:])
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
                host=ui_args.host,
                port=ui_args.port,
                open_browser=ui_args.open_browser,
                read_only=ui_args.read_only,
                allowed_modules=ui_args.allowed_modules,
                allowed_hosts=ui_args.allowed_hosts,
                unsafe_allow_all_modules=ui_args.unsafe_allow_all_modules,
            )
        except (ImportError, ValueError) as err:
            print(str(err), file=sys.stderr)
            return 1
        return 0

    if raw_argv[0] == "schedule":
        sched_parser = build_schedule_parser()
        sched_args = sched_parser.parse_args(raw_argv[1:])
        if not sched_args.cron and sched_args.interval_seconds is None:
            sched_parser.error("Provide at least one of --cron or --interval-seconds.")
        if sched_args.interval_seconds is not None and sched_args.interval_seconds <= 0:
            sched_parser.error("--interval-seconds must be > 0.")
        try:
            asyncio.run(_run_schedule_cli(sched_args))
        except (ImportError, AttributeError, ValueError) as err:
            print(str(err), file=sys.stderr)
            return 1
        return 0

    if raw_argv[0] == "backfill":
        bf_parser = build_backfill_parser()
        bf_args = bf_parser.parse_args(raw_argv[1:])
        if bf_args.start > bf_args.end:
            bf_parser.error("--start must be on or before --end.")
        if bf_args.step_days < 1:
            bf_parser.error("--step-days must be >= 1.")
        if bf_args.max_concurrency < 1:
            bf_parser.error("--max-concurrency must be >= 1.")
        try:
            summaries, display_names = asyncio.run(_run_backfill_cli(bf_args))
        except (ImportError, AttributeError, ValueError) as err:
            print(str(err), file=sys.stderr)
            return 1
        total = len(summaries)
        failed_ids = [tid for tid, s in summaries.items() if s.has_failures()]
        print(
            f"Backfill complete: {total - len(failed_ids)}/{total} partitions succeeded."
        )
        for tid in failed_ids:
            label = display_names.get(tid, tid)
            errors = [o.error for o in summaries[tid].outcomes.values() if o.error]
            detail = f": {errors[0]}" if errors else ""
            print(f"  FAILED: {label}{detail}")
        return 1 if failed_ids else 0

    if raw_argv[0] == "run":
        raw_argv = raw_argv[1:]

    parser = build_parser()
    args = parser.parse_args(raw_argv)
    if args.ui and not args.local:
        parser.error("--ui requires --local (or run `gooigi ui` standalone).")
    try:
        summary = asyncio.run(_run_cli(args))
    except (ImportError, AttributeError, ValueError) as err:
        print(str(err), file=sys.stderr)
        return 1
    except WorkflowFailureError as err:
        err_summary = extract_summary_from_error(err)
        if err_summary is not None:
            print(err_summary.format_ascii())
            return 1
        raise
    if not args.ui:
        print(summary.format_ascii())
    return 1 if summary.has_failures() else 0


if __name__ == "__main__":
    sys.exit(main())
