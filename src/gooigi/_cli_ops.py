"""Operational CLI subcommands: `gooigi runs`, `gooigi backfills`, and `gooigi schedules`."""

from __future__ import annotations

import argparse
from collections.abc import Callable
from datetime import UTC
import json
import os
import sys
from typing import Any

from temporalio.client import Client

from gooigi.backfill import BackfillStatus, BackfillWorkflow
from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.ui.service import WORKFLOW_STATUS_QUERY_MAP, GooigiInspector


def _should_use_color(stream: object = None) -> bool:
    if os.environ.get("NO_COLOR"):
        return False
    if os.environ.get("FORCE_COLOR"):
        return True
    if os.environ.get("TERM") == "dumb":
        return False
    target = sys.stdout if stream is None else stream
    is_tty = getattr(target, "isatty", None)
    return bool(callable(is_tty) and is_tty())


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
        action="store_true",
        default=None,
        help="Bypass is_complete() pruning on the root task.",
    )
    p_rerun.add_argument(
        "--force-upstream",
        action="store_true",
        default=None,
        help="Bypass is_complete() pruning on the root task and all non-ExternalTask upstream tasks.",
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
        detail = await inspector.get_run_detail(args.workflow_id, run_id=args.run_id)
        if args.as_json:
            print(json.dumps(detail, indent=2))
            return 0
        print(f"Workflow: {detail['workflow_id']} ({detail['status']})")
        print(f"Run ID:   {detail['run_id']}")
        print(f"Queue:    {detail['task_queue']}")
        print(f"Summary:  {detail['summary']}")
        rendered = _format_inspect_summary(
            detail,
            color=_should_use_color(),
            verbose=bool(getattr(args, "verbose", False)),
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
    action: str = args.backfills_command

    if action == "list":
        limit = max(1, min(args.limit, 200))
        clauses = ['WorkflowType = "BackfillWorkflow"']
        if args.status:
            mapped = WORKFLOW_STATUS_QUERY_MAP.get(args.status.upper())
            if mapped is None:
                valid = ", ".join(sorted(WORKFLOW_STATUS_QUERY_MAP))
                raise ValueError(
                    f"Invalid status {args.status!r}. Expected one of: {valid}"
                )
            clauses.append(f'ExecutionStatus = "{mapped}"')
        query = " AND ".join(clauses)
        entries: list[dict[str, Any]] = []
        iterator = client.list_workflows(query=query, limit=limit, page_size=limit)
        async for wf in iterator:
            start_iso = (
                wf.start_time.astimezone(UTC).isoformat()
                if wf.start_time is not None and wf.start_time.tzinfo is not None
                else (wf.start_time.isoformat() if wf.start_time is not None else None)
            )
            entries.append(
                {
                    "workflow_id": wf.id,
                    "run_id": wf.run_id,
                    "status": wf.status.name if wf.status is not None else "UNKNOWN",
                    "task_queue": wf.task_queue,
                    "start_time": start_iso,
                }
            )
            if len(entries) >= limit:
                break
        if args.as_json:
            print(json.dumps(entries, indent=2))
            return 0
        if not entries:
            print("No backfills found.")
            return 0
        for item in entries:
            print(
                f"{item['status']:10s}  {item['workflow_id']}  "
                f"[{item['task_queue']}]  {item['start_time'] or ''}"
            )
        return 0

    handle = client.get_workflow_handle(args.workflow_id, run_id=args.run_id)
    desc = await handle.describe()
    if desc.workflow_type != "BackfillWorkflow":
        raise ValueError(
            f"Workflow {args.workflow_id!r} has type {desc.workflow_type!r}; "
            "expected 'BackfillWorkflow'."
        )

    if action == "cancel":
        await handle.cancel()
        print(f"Cancellation requested for backfill {args.workflow_id!r}.")
        return 0

    if action == "inspect":
        status_name = desc.status.name if desc.status is not None else "UNKNOWN"
        bf_status: BackfillStatus | None = None
        if status_name == "RUNNING":
            bf_status = await handle.query(BackfillWorkflow.get_status)
        else:
            try:
                bf_status = await handle.result()
            except Exception:
                bf_status = None
        if args.as_json:
            payload: dict[str, Any] = {
                "workflow_id": desc.id,
                "run_id": desc.run_id,
                "status": status_name,
                "task_queue": desc.task_queue,
            }
            if bf_status is not None:
                payload.update(
                    {
                        "total": bf_status.total,
                        "completed": bf_status.completed,
                        "succeeded": bf_status.succeeded,
                        "failed": bf_status.failed,
                        "running": bf_status.running,
                        "pending": bf_status.pending,
                        "failed_task_ids": list(bf_status.failed_task_ids),
                    }
                )
            print(json.dumps(payload, indent=2))
            return 0
        print(f"Backfill: {desc.id} ({status_name})")
        print(f"Run ID:   {desc.run_id}")
        print(f"Queue:    {desc.task_queue}")
        if bf_status is not None:
            print(
                f"Progress: {bf_status.completed}/{bf_status.total} "
                f"(succeeded={bf_status.succeeded}, failed={bf_status.failed}, "
                f"running={bf_status.running}, pending={bf_status.pending})"
            )
            for tid in bf_status.failed_task_ids:
                print(f"  FAILED: {tid}")
        return 0

    raise ValueError(f"Unknown backfills action: {action!r}")


async def run_schedules_cli(args: argparse.Namespace, client: Client) -> int:
    """Execute a `gooigi schedules <action>` command."""
    action: str = args.schedules_command

    if action == "list":
        entries: list[dict[str, Any]] = []
        iterator = await client.list_schedules()
        async for entry in iterator:
            state = entry.schedule.state if entry.schedule is not None else None
            entries.append(
                {
                    "id": entry.id,
                    "paused": bool(state.paused) if state is not None else False,
                    "note": state.note if state is not None else None,
                }
            )
        if args.as_json:
            print(json.dumps(entries, indent=2))
            return 0
        if not entries:
            print("No schedules found.")
            return 0
        for item in entries:
            status = "PAUSED" if item["paused"] else "ACTIVE"
            suffix = f"  ({item['note']})" if item["note"] else ""
            print(f"{status:6s}  {item['id']}{suffix}")
        return 0

    handle = client.get_schedule_handle(args.schedule_id)
    if action == "pause":
        if args.note is not None:
            await handle.pause(note=args.note)
        else:
            await handle.pause()
        print(f"Paused schedule {args.schedule_id!r}.")
        return 0

    if action == "unpause":
        if args.note is not None:
            await handle.unpause(note=args.note)
        else:
            await handle.unpause()
        print(f"Unpaused schedule {args.schedule_id!r}.")
        return 0

    if action == "trigger":
        await handle.trigger()
        print(f"Triggered schedule {args.schedule_id!r}.")
        return 0

    if action == "delete":
        await handle.delete()
        print(f"Deleted schedule {args.schedule_id!r}.")
        return 0

    raise ValueError(f"Unknown schedules action: {action!r}")
