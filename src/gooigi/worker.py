"""Helpers for running Temporal workers, resource managers, and Gooigi tasks."""

from __future__ import annotations

from typing import Any
import uuid

from temporalio.client import Client, WorkflowFailureError, WorkflowHandle
from temporalio.exceptions import ApplicationError, WorkflowAlreadyStartedError
from temporalio.worker import Worker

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


def create_worker(
    client: Client,
    task_queue: str = "default",
    *,
    include_workflows: bool = True,
    heartbeat_interval_seconds: float = 5.0,
    max_concurrent_activities: int | None = None,
) -> Worker:
    """Create a Temporal `Worker` configured for Gooigi.

    Set `include_workflows=False` to spin up a specialized activity-only
    worker pool (for example, `task_queue="gpu"`).
    """
    activities = GooigiActivities(
        client, heartbeat_interval_seconds=heartbeat_interval_seconds
    )
    workflows = [DAGWorkflow, ResourceManagerWorkflow] if include_workflows else []
    return Worker(
        client,
        task_queue=task_queue,
        workflows=workflows,
        activities=[
            activities.is_complete,
            activities.requires,
            activities.run,
            activities.acquire_resources,
        ],
        max_concurrent_activities=max_concurrent_activities,
    )


async def ensure_resource_manager(
    client: Client,
    capacity: dict[str, int],
    *,
    workflow_id: str = DEFAULT_RESOURCE_MANAGER_ID,
    task_queue: str = "default",
    continue_as_new_threshold: int = 500,
) -> WorkflowHandle[ResourceManagerWorkflow, None]:
    """Start the global `ResourceManagerWorkflow` if not already running."""
    state = ResourceState(
        capacity=dict(capacity),
        continue_as_new_threshold=continue_as_new_threshold,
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
        return handle


def extract_summary_from_error(
    err: WorkflowFailureError,
) -> ExecutionSummary | None:
    """Decode the structured `ExecutionSummary` attached to a failed DAG workflow."""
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
) -> ExecutionSummary:
    """Execute a `Task` DAG via `DAGWorkflow`.

    By default `fail_workflow_on_task_error=True` so failed tasks fail the
    Temporal workflow execution (with the formatted ASCII summary as the
    error message and structured `ExecutionSummary` in error details).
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
