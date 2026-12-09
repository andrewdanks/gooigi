"""Temporal Activities that execute user-defined LuigiTask code.

All user I/O and Python execution happens here rather than inside Workflows so
Temporal replay determinism is never violated.
"""

from __future__ import annotations

import asyncio
from collections.abc import Generator, Mapping
import contextlib
import contextvars
import inspect
from typing import Any

from temporalio import activity
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError

from temporal_luigi.spec import TaskSpec
from temporal_luigi.task import (
    _UNSET,
    LuigiTask,
    bind_progress_context,
    resolve_task_outputs,
)

_GENERATOR_EXHAUSTED = object()


def _normalize_tasks(value: Any) -> list[TaskSpec]:
    """Normalize a single LuigiTask, list/tuple, or mapping of LuigiTasks into TaskSpecs."""
    if value is None:
        return []
    if isinstance(value, LuigiTask):
        return [TaskSpec.from_task(value)]
    if isinstance(value, Mapping):
        items = list(value.values())
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        raise TypeError(
            "Expected LuigiTask, Sequence[LuigiTask], or Mapping[str, LuigiTask], "
            f"got {type(value).__name__}"
        )

    specs: list[TaskSpec] = []
    for item in items:
        if not isinstance(item, LuigiTask):
            raise TypeError(
                f"Expected LuigiTask in dependency collection, got {type(item).__name__}"
            )
        specs.append(TaskSpec.from_task(item))
    return specs


def _check_complete(spec: TaskSpec, effective_version: str | None = None) -> bool:
    task = spec.instantiate()
    return bool(task.complete_for_version(effective_version))


def _get_requires(spec: TaskSpec) -> list[TaskSpec]:
    task = spec.instantiate()
    return _normalize_tasks(task.requires())


def _advance_generator(gen: Generator[Any, Any, Any], send_value: Any) -> Any:
    try:
        return gen.send(send_value)
    except StopIteration:
        return _GENERATOR_EXHAUSTED


async def _heartbeat_loop(
    interval_seconds: float, status_state: dict[str, Any] | None = None
) -> None:
    """Periodically heartbeat the active Temporal Activity until cancelled."""
    while True:
        await asyncio.sleep(interval_seconds)
        if status_state:
            activity.heartbeat(dict(status_state))
        else:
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
    async def is_complete(
        self, spec: TaskSpec, effective_version: str | None = None
    ) -> bool:
        """Check whether ``spec`` is already complete (and matches ``effective_version``)."""
        return await asyncio.to_thread(_check_complete, spec, effective_version)

    @activity.defn
    async def requires(self, spec: TaskSpec) -> list[TaskSpec]:
        """Evaluate ``task.requires()`` and return serialized dependency specs."""
        return await asyncio.to_thread(_get_requires, spec)

    @activity.defn
    async def run(self, spec: TaskSpec, effective_version: str | None = None) -> None:
        """Execute ``task.run()``, supporting dynamic ``yield``, checkpoints, and versioning.

        * Re-checks ``task.complete_for_version()`` as a version-aware idempotency guard.
        * Hydrates ``get_last_progress()`` / ``get_last_checkpoint()`` from Temporal's
          ``activity.info().heartbeat_details`` so retries can resume mid-work.
        * Bridges ``set_status_message()``, ``set_progress_percentage()``, and
          ``set_checkpoint()`` into Temporal Activity Heartbeat details.
        * Supports dynamic ``yield`` dependencies via ``add_dynamic_deps`` Workflow
          Updates and sends yielded ``output()`` targets back into the generator.
        * Records ``effective_version`` metadata onto output targets on completion.
        """
        task = await asyncio.to_thread(spec.instantiate)
        # Version-aware idempotency guard: skip re-running if output already matches.
        if await asyncio.to_thread(task.complete_for_version, effective_version):
            return

        info = activity.info()
        loop = asyncio.get_running_loop()
        act_ctx = contextvars.copy_context()

        status_state: dict[str, Any] = {}
        if info.heartbeat_details:
            last_hb = info.heartbeat_details[0]
            if isinstance(last_hb, Mapping):
                status_state.update(last_hb)

        def _on_progress(
            message: str | None, percentage: float | None, checkpoint: Any
        ) -> None:
            if message is not None:
                status_state["status_message"] = message
            if percentage is not None:
                status_state["progress_percentage"] = percentage
            if checkpoint is not _UNSET:
                status_state["checkpoint"] = checkpoint
            payload = dict(status_state)
            loop.call_soon_threadsafe(act_ctx.run, activity.heartbeat, payload)

        def _read_progress() -> dict[str, Any] | None:
            return dict(status_state) if status_state else None

        heartbeat_task = asyncio.create_task(
            _heartbeat_loop(self.heartbeat_interval_seconds, status_state)
        )
        gen: Generator[Any, Any, Any] | None = None
        try:
            with bind_progress_context(_on_progress, _read_progress):
                result = await asyncio.to_thread(task.run)
                if inspect.isgenerator(result):
                    gen = result
                    if info.workflow_id is None:
                        raise ApplicationError(
                            "Dynamic yield requires run() to execute inside a workflow",
                            non_retryable=True,
                        )
                    handle = self.client.get_workflow_handle(
                        info.workflow_id,
                        run_id=info.workflow_run_id,
                    )

                    send_value: Any = None
                    while True:
                        yielded = await asyncio.to_thread(
                            _advance_generator, gen, send_value
                        )
                        if yielded is _GENERATOR_EXHAUSTED:
                            break

                        dep_specs = _normalize_tasks(yielded)
                        if not dep_specs:
                            send_value = resolve_task_outputs(yielded)
                            continue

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

                        send_value = resolve_task_outputs(yielded)

            if effective_version is not None:
                await asyncio.to_thread(task.record_output_version, effective_version)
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
        """Acquire logical resources from ``ResourceManagerWorkflow`` with heartbeating."""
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
