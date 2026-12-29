"""Operational CLI subcommands: `gooigi runs`, `gooigi backfills`, and `gooigi schedules`."""

from __future__ import annotations

import argparse
from collections.abc import Callable
import json
import os
import sys
from typing import Any

from temporalio.client import Client

from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.ui.service import GooigiInspector


def should_use_color(stream: object = None) -> bool:
    """Return `True` when ANSI colors should be emitted to `stream`.

    Honors `NO_COLOR`, `FORCE_COLOR` (ignoring `0`/`false`/`no`), `TERM=dumb`,
    and TTY detection.
    """
    if os.environ.get("NO_COLOR"):
        return False
    force_val = os.environ.get("FORCE_COLOR", "").strip().lower()
    if force_val and force_val not in ("0", "false", "no"):
        return True
    if os.environ.get("TERM") == "dumb":
        return False
    target = sys.stdout if stream is None else stream
    is_tty = getattr(target, "isatty", None)
    return bool(callable(is_tty) and is_tty())


_should_use_color = should_use_color


def _format_inspect_summary(
    detail: dict[str, Any], *, color: bool, verbose: bool
) -> str:
    nodes = detail.get("nodes")
    if isinstance(nodes, dict) and nodes and (color or verbose):
        outcomes = {
            tid: TaskOutcome(
                task_id=str(node.get("task_id") or tid),
                status=TaskStatus(node["status"]),
                error=node.get("error"),
                label=node.get("label"),
                started_at=node.get("started_at"),
                finished_at=node.get("finished_at"),
            )
            for tid, node in nodes.items()
            if isinstance(node, dict) and "status" in node
        }
        summary = ExecutionSummary(
            root_task_id=str(detail.get("root_task_id") or ""),
            outcomes=outcomes,
            started_at=detail.get("start_time"),
            finished_at=detail.get("close_time"),
        )
        return summary.format(color=color, verbose=verbose)
    return str(detail.get("summary_text") or "")


def build_runs_parser(
    add_connection_args: Callable[[argparse.ArgumentParser], None],
) -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi runs`."""
    parser = argparse.ArgumentParser(
        prog="gooigi runs",
        description="Inspect, cancel, and re-run Gooigi DAG workflows.",
    )
    sub = parser.add_subparsers(dest="runs_command", required=True, metavar="ACTION")

    p_list = sub.add_parser("list", help="List recent DAG workflow runs.")
    add_connection_args(p_list)
    p_list.add_argument(
        "--status",
        default=None,
        help="Filter by workflow status (e.g. RUNNING, COMPLETED, FAILED).",
    )
    p_list.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Maximum runs to return (default: 25, max: 200).",
    )
    p_list.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON instead of a table.",
    )

    p_inspect = sub.add_parser("inspect", help="Show details for a DAG workflow run.")
    add_connection_args(p_inspect)
    p_inspect.add_argument("workflow_id", help="Workflow ID to inspect.")
    p_inspect.add_argument("--run-id", default=None, help="Optional Temporal run ID.")
    p_inspect.add_argument(
        "-v",
        "--verbose",
        action="store_true",
        help="Show all tasks in the execution summary without capping large sections.",
    )
    p_inspect.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output full JSON snapshot instead of the execution summary.",
    )

    p_cancel = sub.add_parser(
        "cancel", help="Request cancellation of a running DAG workflow."
    )
    add_connection_args(p_cancel)
    p_cancel.add_argument("workflow_id", help="Workflow ID to cancel.")
    p_cancel.add_argument("--run-id", default=None, help="Optional Temporal run ID.")

    p_rerun = sub.add_parser("rerun", help="Re-run a previous DAG workflow.")
    add_connection_args(p_rerun)
    p_rerun.add_argument("workflow_id", help="Source workflow ID to re-run.")
    p_rerun.add_argument(
        "--run-id", default=None, help="Optional source Temporal run ID."
    )
    p_rerun.add_argument(
        "--task-queue", default=None, help="Override Temporal task queue."
    )
    p_rerun.add_argument(
        "--resource-manager-id",
        default=None,
        help="Override ResourceManagerWorkflow ID.",
    )
    p_rerun.add_argument(
        "--max-attempts",
        type=int,
        default=None,
        help="Override default max_attempts for run() activities.",
    )
    p_rerun.add_argument(
        "--params",
        default=None,
        metavar="JSON",
        help="Optional JSON object overriding root task parameters.",
    )
    p_rerun.add_argument(
        "--force",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Bypass (or keep) is_complete() pruning on the root task.",
    )
    p_rerun.add_argument(
        "--force-upstream",
        action=argparse.BooleanOptionalAction,
        default=None,
        help="Bypass (or keep) is_complete() pruning on the root task and all non-ExternalTask upstream tasks.",
    )
    p_rerun.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON result.",
    )
    return parser


def build_backfills_parser(
    add_connection_args: Callable[[argparse.ArgumentParser], None],
) -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi backfills`."""
    parser = argparse.ArgumentParser(
        prog="gooigi backfills",
        description="List, inspect, and cancel durable Gooigi BackfillWorkflow runs.",
    )
    sub = parser.add_subparsers(
        dest="backfills_command", required=True, metavar="ACTION"
    )

    p_list = sub.add_parser("list", help="List recent BackfillWorkflow runs.")
    add_connection_args(p_list)
    p_list.add_argument(
        "--status",
        default=None,
        help="Filter by workflow status (e.g. RUNNING, COMPLETED, FAILED).",
    )
    p_list.add_argument(
        "--limit",
        type=int,
        default=25,
        help="Maximum backfills to return (default: 25, max: 200).",
    )
    p_list.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON instead of a table.",
    )

    p_inspect = sub.add_parser(
        "inspect", help="Show progress and failures for a BackfillWorkflow run."
    )
    add_connection_args(p_inspect)
    p_inspect.add_argument("workflow_id", help="Backfill workflow ID to inspect.")
    p_inspect.add_argument("--run-id", default=None, help="Optional Temporal run ID.")
    p_inspect.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON status.",
    )

    p_cancel = sub.add_parser(
        "cancel", help="Request cancellation of a running BackfillWorkflow."
    )
    add_connection_args(p_cancel)
    p_cancel.add_argument("workflow_id", help="Backfill workflow ID to cancel.")
    p_cancel.add_argument("--run-id", default=None, help="Optional Temporal run ID.")
    return parser


def build_schedules_parser(
    add_connection_args: Callable[[argparse.ArgumentParser], None],
) -> argparse.ArgumentParser:
    """Build the `argparse.ArgumentParser` for `gooigi schedules`."""
    parser = argparse.ArgumentParser(
        prog="gooigi schedules",
        description="List, pause, unpause, trigger, and delete Gooigi Temporal Schedules.",
    )
    sub = parser.add_subparsers(
        dest="schedules_command", required=True, metavar="ACTION"
    )

    p_list = sub.add_parser("list", help="List Temporal Schedules in the namespace.")
    add_connection_args(p_list)
    p_list.add_argument(
        "--limit",
        type=int,
        default=100,
        help="Maximum schedules to return (default: 100, max: 500).",
    )
    p_list.add_argument(
        "--json",
        dest="as_json",
        action="store_true",
        help="Output JSON instead of a table.",
    )

    p_pause = sub.add_parser("pause", help="Pause a schedule.")
    add_connection_args(p_pause)
    p_pause.add_argument("schedule_id", help="Schedule ID to pause.")
    p_pause.add_argument("--note", default=None, help="Optional pause note.")

    p_unpause = sub.add_parser("unpause", help="Unpause a schedule.")
    add_connection_args(p_unpause)
    p_unpause.add_argument("schedule_id", help="Schedule ID to unpause.")
    p_unpause.add_argument("--note", default=None, help="Optional unpause note.")

    p_trigger = sub.add_parser("trigger", help="Immediately trigger a schedule run.")
    add_connection_args(p_trigger)
    p_trigger.add_argument("schedule_id", help="Schedule ID to trigger.")

    p_delete = sub.add_parser("delete", help="Delete a schedule.")
    add_connection_args(p_delete)
    p_delete.add_argument("schedule_id", help="Schedule ID to delete.")
    return parser


async def run_runs_cli(args: argparse.Namespace, client: Client) -> int:
    """Execute a `gooigi runs <action>` command."""
    inspector = GooigiInspector(client)
    action: str = args.runs_command

    if action == "list":
        limit = max(1, min(args.limit, 200))
        runs = await inspector.list_runs(limit=limit, status=args.status)
        if args.as_json:
            print(json.dumps(runs, indent=2))
            return 0
        if not runs:
            print("No DAG runs found.")
            return 0
        for r in runs:
            print(
                f"{r['status']:10s}  {r['workflow_id']}  "
                f"[{r['task_queue']}]  {r['summary']}"
            )
        return 0

    if action == "inspect":
        verbose = bool(getattr(args, "verbose", False))
        detail = await inspector.get_run_detail(
            args.workflow_id, run_id=args.run_id, verbose=verbose
        )
        if args.as_json:
            print(json.dumps(detail, indent=2))
            return 0
        print(f"Workflow: {detail['workflow_id']} ({detail['status']})")
        print(f"Run ID:   {detail['run_id']}")
        print(f"Queue:    {detail['task_queue']}")
        print(f"Summary:  {detail['summary']}")
        if detail.get("history_truncated"):
            print(
                "Note:     Event history was truncated at 10,000 events; "
                "final summary counts remain authoritative."
            )
        rendered = _format_inspect_summary(
            detail,
            color=should_use_color(),
            verbose=verbose,
        )
        if rendered:
            print()
            print(rendered)
        elif detail["snapshot_error"]:
            print(f"Snapshot unavailable: {detail['snapshot_error']}")
        return 0

    if action == "cancel":
        await inspector.cancel_run(args.workflow_id, run_id=args.run_id)
        print(f"Cancellation requested for {args.workflow_id!r}.")
        return 0

    if action == "rerun":
        params_override: dict[str, Any] | None = None
        if args.params is not None:
            parsed = json.loads(args.params)
            if not isinstance(parsed, dict):
                raise ValueError("--params must be a JSON object.")
            params_override = parsed
        result = await inspector.rerun_run(
            args.workflow_id,
            run_id=args.run_id,
            params_override=params_override,
            task_queue_override=args.task_queue,
            resource_manager_id_override=args.resource_manager_id,
            max_attempts_override=args.max_attempts,
            force_override=args.force,
            force_upstream_override=args.force_upstream,
        )
        if args.as_json:
            print(json.dumps(result, indent=2))
        else:
            print(
                f"Started re-run {result['workflow_id']!r} "
                f"on queue {result['task_queue']!r} ({result['summary']})."
            )
        return 0

    raise ValueError(f"Unknown runs action: {action!r}")


async def run_backfills_cli(args: argparse.Namespace, client: Client) -> int:
    """Execute a `gooigi backfills <action>` command."""
    inspector = GooigiInspector(client)
    action: str = args.backfills_command

    if action == "list":
        limit = max(1, min(args.limit, 200))
        entries = await inspector.list_backfills(limit=limit, status=args.status)
        if args.as_json:
            print(json.dumps(entries, indent=2))
            return 0
        if not entries:
            print("No backfills found.")
            return 0
        for item in entries:
            prog = (
                f"  {item['completed']}/{item['total']}"
                if item.get("total") is not None
                else ""
            )
            print(
                f"{item['status']:16s}  {item['workflow_id']}  "
                f"[{item['task_queue']}]{prog}  {item['start_time'] or ''}"
            )
        return 0

    if action == "cancel":
        await inspector.cancel_backfill(args.workflow_id, run_id=args.run_id)
        print(f"Cancellation requested for backfill {args.workflow_id!r}.")
        return 0

    if action == "inspect":
        detail = await inspector.get_backfill_detail(
            args.workflow_id, run_id=args.run_id
        )
        if args.as_json:
            print(json.dumps(detail, indent=2))
            return 0
        print(f"Backfill: {detail['workflow_id']} ({detail['status']})")
        print(f"Run ID:   {detail['run_id']}")
        print(f"Queue:    {detail['task_queue']}")
        if detail["total"] > 0 or detail["status"] in ("RUNNING", "COMPLETED"):
            print(
                f"Progress: {detail['completed']}/{detail['total']} "
                f"(succeeded={detail['succeeded']}, failed={detail['failed']}, "
                f"running={detail['running']}, pending={detail['pending']})"
            )
            for tid in detail["failed_task_ids"]:
                print(f"  FAILED: {tid}")
        return 0

    raise ValueError(f"Unknown backfills action: {action!r}")


async def run_schedules_cli(args: argparse.Namespace, client: Client) -> int:
    """Execute a `gooigi schedules <action>` command."""
    inspector = GooigiInspector(client)
    action: str = args.schedules_command

    if action == "list":
        limit = max(1, min(getattr(args, "limit", 100), 500))
        entries = await inspector.list_schedules(limit=limit)
        if args.as_json:
            print(json.dumps(entries, indent=2))
            return 0
        if not entries:
            print("No schedules found.")
            return 0
        for item in entries:
            status = "PAUSED" if item["paused"] else "ACTIVE"
            cadence_parts = list(item.get("cron_expressions") or [])
            for iv in item.get("intervals_seconds") or []:
                cadence_parts.append(f"every {iv:g}s")
            cadence = f"  [{', '.join(cadence_parts)}]" if cadence_parts else ""
            suffix = f"  ({item['note']})" if item["note"] else ""
            print(f"{status:6s}  {item['id']}{cadence}{suffix}")
        return 0

    if action == "pause":
        await inspector.pause_schedule(args.schedule_id, note=args.note)
        print(f"Paused schedule {args.schedule_id!r}.")
        return 0

    if action == "unpause":
        await inspector.unpause_schedule(args.schedule_id, note=args.note)
        print(f"Unpaused schedule {args.schedule_id!r}.")
        return 0

    if action == "trigger":
        await inspector.trigger_schedule(args.schedule_id)
        print(f"Triggered schedule {args.schedule_id!r}.")
        return 0

    if action == "delete":
        await inspector.delete_schedule(args.schedule_id)
        print(f"Deleted schedule {args.schedule_id!r}.")
        return 0

    raise ValueError(f"Unknown schedules action: {action!r}")
