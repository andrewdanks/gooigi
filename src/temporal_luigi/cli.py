"""CLI runner for executing a `LuigiTask` on Temporal."""

from __future__ import annotations

import argparse
import asyncio
import importlib
from importlib.metadata import PackageNotFoundError, version
import json
import os
import sys
from typing import Any

from temporalio.client import Client, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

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
    task = task_cls(**params)
    if not isinstance(task, LuigiTask):
        raise SystemExit(f"{module_name}.{class_name} is not a LuigiTask subclass.")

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


def build_parser() -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for the `temporal-luigi` CLI."""
    parser = argparse.ArgumentParser(
        prog="temporal-luigi",
        description="Run a Temporal-Luigi task and print the Luigi ASCII summary.",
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
    parser = build_parser()
    args = parser.parse_args(argv)
    try:
        summary = asyncio.run(_run_cli(args))
    except WorkflowFailureError as err:
        err_summary = extract_summary_from_error(err)
        if err_summary is not None:
            print(err_summary.format_ascii())
            return 1
        raise
    print(summary.format_ascii())
    return 1 if summary.has_failures() else 0


if __name__ == "__main__":
    sys.exit(main())
