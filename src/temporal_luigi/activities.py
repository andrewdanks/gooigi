"""Temporal Activities that execute user-defined `LuigiTask` code.

All user I/O and Python execution happens here rather than inside Workflows so
Temporal replay determinism is never violated.
"""

from __future__ import annotations

import asyncio
from collections.abc import Generator, Sequence
import contextlib
import inspect
from typing import Any

from temporalio import activity
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError

from temporal_luigi.spec import TaskSpec
from temporal_luigi.task import LuigiTask

_GENERATOR_EXHAUSTED = object()


def _normalize_tasks(value: Any) -> list[TaskSpec]:
    """Normalize a single `LuigiTask` or sequence of `LuigiTask`s into `TaskSpec`s."""
    if value is None:
        return []
    if isinstance(value, LuigiTask):
        return [TaskSpec.from_task(value)]
    if isinstance(value, Sequence) and not isinstance(value, (str, bytes)):
        specs: list[TaskSpec] = []
        for item in value:
            if not isinstance(item, LuigiTask):
                raise TypeError(
                    f"Expected LuigiTask in dependency collection, got {type(item).__name__}"
                )
            specs.append(TaskSpec.from_task(item))
        return specs
    raise TypeError(
        f"Expected LuigiTask or Sequence[LuigiTask], got {type(value).__name__}"
    )


def _check_complete(spec: TaskSpec) -> bool:
    task = spec.instantiate()
    return bool(task.complete())


def _get_requires(spec: TaskSpec) -> list[TaskSpec]:
    task = spec.instantiate()
    return _normalize_tasks(task.requires())


def _advance_generator(gen: Generator[Any, Any, Any]) -> Any:
    try:
        return next(gen)
    except StopIteration:
        return _GENERATOR_EXHAUSTED


async def _heartbeat_loop(interval_seconds: float) -> None:
    """Periodically heartbeat the active Temporal Activity until cancelled."""
    while True:
        await asyncio.sleep(interval_seconds)
        activity.heartbeat()


class LuigiActivities:
    """Class-based Temporal Activity bundle for executing Luigi tasks."""

    def __init__(
        self,
        client: Client,
        heartbeat_interval_seconds: float = 5.0,
    ) -> None:
        self.client = client
        self.heartbeat_interval_seconds = heartbeat_interval_seconds

    @activity.defn
    async def luigi_is_complete(self, spec: TaskSpec) -> bool:
        """Check whether `spec` is already complete."""
        return await asyncio.to_thread(_check_complete, spec)

    @activity.defn
    async def luigi_requires(self, spec: TaskSpec) -> list[TaskSpec]:
        """Evaluate `task.requires()` and return serialized dependency specs."""
        return await asyncio.to_thread(_get_requires, spec)

    @activity.defn
    async def luigi_run(self, spec: TaskSpec) -> None:
        """Execute `task.run()`, supporting dynamic `yield` dependencies.

        If `task.run()` is a generator, each yielded `LuigiTask` (or list of
        tasks) is sent back to the parent `LuigiDAGWorkflow` via the
        `add_dynamic_deps` Workflow Update while a background task sends
        periodic heartbeats.
        """
        task = await asyncio.to_thread(spec.instantiate)
        # Idempotency guard: if a previous attempt or concurrent DAG already
        # materialized this task's output, skip re-running user code.
        if await asyncio.to_thread(task.complete):
            activity.logger.debug(
                "Skipping luigi_run; task already complete: %s", spec.task_id()
            )
            return

        heartbeat_task = asyncio.create_task(
            _heartbeat_loop(self.heartbeat_interval_seconds)
        )
        gen: Generator[Any, Any, Any] | None = None
        try:
            result = await asyncio.to_thread(task.run)
            if not inspect.isgenerator(result):
                return

            active_gen: Generator[Any, Any, Any] = result
            gen = active_gen
            info = activity.info()
            if info.workflow_id is None:
                raise ApplicationError(
                    "Dynamic yield requires luigi_run to execute inside a workflow",
                    non_retryable=True,
                )
            handle = self.client.get_workflow_handle(
                info.workflow_id,
                run_id=info.workflow_run_id,
            )

            while True:
                yielded = await asyncio.to_thread(_advance_generator, active_gen)
                if yielded is _GENERATOR_EXHAUSTED:
                    break

                dep_specs = _normalize_tasks(yielded)
                if not dep_specs:
                    continue

                activity.logger.debug(
                    "Sending %d dynamic dep(s) from %s to workflow %s",
                    len(dep_specs),
                    spec.task_id(),
                    info.workflow_id,
                )
                try:
                    ok = await handle.execute_update(
                        "add_dynamic_deps",
                        args=[spec.task_id(), dep_specs],
                        result_type=bool,
                    )
                except WorkflowUpdateFailedError as err:
                    detail = str(err.cause) if err.cause else str(err)
                    raise ApplicationError(
                        detail,
                        type="DynamicDependencyRejected",
                        non_retryable=True,
                    ) from err

                if not ok:
                    raise ApplicationError(
                        f"Dynamic dependency failed for {spec.task_id()}",
                        type="UpstreamFailed",
                        non_retryable=True,
                    )
        finally:
            if gen is not None:
                gen.close()
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task

    @activity.defn
    async def acquire_resources(
        self,
        resource_manager_id: str,
        lease_id: str,
        req: dict[str, int],
    ) -> None:
        """Acquire logical resources from `ResourceManagerWorkflow` with heartbeating."""
        heartbeat_task = asyncio.create_task(
            _heartbeat_loop(self.heartbeat_interval_seconds)
        )
        try:
            handle = self.client.get_workflow_handle(resource_manager_id)
            try:
                await handle.execute_update("acquire", args=[lease_id, req])
            except WorkflowUpdateFailedError as err:
                detail = str(err.cause) if err.cause else str(err)
                raise ApplicationError(
                    detail,
                    type="InvalidResourceRequest",
                    non_retryable=True,
                ) from err
        finally:
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task
