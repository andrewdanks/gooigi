"""CLI runner for executing a `LuigiTask` on Temporal."""

from __future__ import annotations

import argparse
import asyncio
import contextlib
import importlib
from importlib.metadata import PackageNotFoundError, version
import json
import os
import sys
from typing import Any

from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from temporal_luigi.codec import instantiate_task_class
from temporal_luigi.models import ExecutionSummary
from temporal_luigi.resources import DEFAULT_RESOURCE_MANAGER_ID
from temporal_luigi.task import LuigiTask
from temporal_luigi.worker import (
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    run_task,
)


def _package_version() -> str:
    try:
        return version("temporal-luigi")
    except PackageNotFoundError:  # pragma: no cover
        return "0.0.0"


def _parse_task_spec(value: str) -> tuple[str, str]:
    """Validate and split a `module.path:ClassName` CLI task specifier."""
    if ":" not in value:
        raise argparse.ArgumentTypeError(
            f"Invalid task specifier {value!r}. Expected 'module.path:ClassName'."
        )
    module_name, class_name = value.split(":", 1)
    if not module_name or not class_name:
        raise argparse.ArgumentTypeError(
            f"Invalid task specifier {value!r}. Expected 'module.path:ClassName'."
        )
    return module_name, class_name


def _parse_param(item: str) -> tuple[str, Any]:
    """Parse a single `KEY=VALUE` parameter, JSON-decoding values when valid."""
    if "=" not in item:
        raise argparse.ArgumentTypeError(f"Expected KEY=VALUE format, got {item!r}")
    key, raw_val = item.split("=", 1)
    if not key:
        raise argparse.ArgumentTypeError(f"Parameter name cannot be empty in {item!r}")
    try:
        return key, json.loads(raw_val)
    except json.JSONDecodeError:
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


async def _run_cli(args: argparse.Namespace) -> ExecutionSummary:
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.insert(0, cwd)

    module_name, class_name = args.task
    params = dict(args.param)
    mod = importlib.import_module(module_name)
    task_cls = getattr(mod, class_name)
    if not isinstance(task_cls, type) or not issubclass(task_cls, LuigiTask):
        raise SystemExit(f"{module_name}.{class_name} is not a LuigiTask subclass.")
    try:
        task = instantiate_task_class(task_cls, params)
    except (TypeError, ValueError) as err:
        raise SystemExit(
            f"Invalid parameters for {module_name}.{class_name}: {err}"
        ) from err

    resources_capacity = dict(args.resource)
    rm_id = args.resource_manager_id if resources_capacity else None

    if args.local:
        async with (
            await WorkflowEnvironment.start_local() as env,
            create_worker(env.client, task_queue=args.task_queue),
        ):
            if rm_id is not None:
                await ensure_resource_manager(
                    env.client,
                    resources_capacity,
                    workflow_id=rm_id,
                    task_queue=args.task_queue,
                )
            if args.ui:
                from temporal_luigi.ui import running_ui_server

                async with running_ui_server(
                    env.client,
                    host=args.ui_host,
                    port=args.ui_port,
                    target_host="local-ephemeral",
                ) as ui_url:
                    print(f"Temporal-Luigi UI running at {ui_url}", flush=True)
                    summary: ExecutionSummary | None = None
                    try:
                        summary = await run_task(
                            env.client,
                            task,
                            task_queue=args.task_queue,
                            resource_manager_id=rm_id,
                            fail_workflow_on_task_error=args.fail_on_error,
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
                resource_manager_id=rm_id,
                fail_workflow_on_task_error=args.fail_on_error,
            )

    client = await Client.connect(args.target_host, namespace=args.namespace)
    if rm_id is not None:
        await ensure_resource_manager(
            client,
            resources_capacity,
            workflow_id=rm_id,
            task_queue=args.task_queue,
        )
    return await run_task(
        client,
        task,
        task_queue=args.task_queue,
        resource_manager_id=rm_id,
        fail_workflow_on_task_error=args.fail_on_error,
    )


def build_ui_parser() -> argparse.ArgumentParser:
    """Build the ``argparse.ArgumentParser`` for ``temporal-luigi ui``."""
    parser = argparse.ArgumentParser(
        prog="temporal-luigi ui",
        description="Launch the stateless Temporal-Luigi Web UI server.",
    )
    parser.add_argument(
        "--target-host",
        default="localhost:7233",
        help="Temporal server address (default: localhost:7233).",
    )
    parser.add_argument(
        "--namespace",
        default="default",
        help="Temporal namespace (default: default).",
    )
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
    return parser


def build_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for the `temporal-luigi` CLI."""
    parser = argparse.ArgumentParser(
        prog="temporal-luigi",
        description=(
            "Run a Temporal-Luigi task and print the Luigi ASCII summary. "
            "Use `temporal-luigi ui` to launch the Web UI server."
        ),
    )
    parser.add_argument(
        "--version",
        action="version",
        version=f"%(prog)s {_package_version()}",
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
        help="Task parameter (JSON-parsed if valid JSON, else string). Repeatable.",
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
        "--target-host",
        default="localhost:7233",
        help="Temporal server address when not using --local (default: localhost:7233).",
    )
    parser.add_argument(
        "--namespace",
        default="default",
        help="Temporal namespace (default: default).",
    )
    parser.add_argument(
        "--task-queue",
        default="default",
        help="Temporal task queue (default: default).",
    )
    parser.add_argument(
        "--resource",
        action="append",
        default=[],
        type=_parse_resource,
        metavar="NAME=CAPACITY",
        help="Configure global logical resource capacity (e.g. db=2). Repeatable.",
    )
    parser.add_argument(
        "--resource-manager-id",
        default=DEFAULT_RESOURCE_MANAGER_ID,
        help=f"Workflow ID for ResourceManagerWorkflow (default: {DEFAULT_RESOURCE_MANAGER_ID}).",
    )
    parser.add_argument(
        "--no-fail-on-error",
        dest="fail_on_error",
        action="store_false",
        default=True,
        help="Complete the Temporal workflow even if tasks fail (returns summary instead of failing).",
    )
    return parser


def main(argv: list[str] | None = None) -> int:
    """Entry point for the `temporal-luigi` CLI."""
    raw_argv = list(sys.argv[1:] if argv is None else argv)

    if raw_argv and raw_argv[0] == "ui":
        ui_args = build_ui_parser().parse_args(raw_argv[1:])
        try:
            from temporal_luigi.ui import run_ui_server
        except ImportError as err:
            print(str(err), file=sys.stderr)
            return 1
        try:
            run_ui_server(
                target_host=ui_args.target_host,
                namespace=ui_args.namespace,
                host=ui_args.host,
                port=ui_args.port,
                open_browser=ui_args.open_browser,
            )
        except ImportError as err:
            print(str(err), file=sys.stderr)
            return 1
        return 0

    if raw_argv and raw_argv[0] == "run":
        raw_argv = raw_argv[1:]

    parser = build_parser()
    args = parser.parse_args(raw_argv)
    if args.ui and not args.local:
        parser.error("--ui requires --local (or run `temporal-luigi ui` standalone).")
    try:
        summary = asyncio.run(_run_cli(args))
    except ImportError as err:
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
