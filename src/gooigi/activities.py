"""Temporal Activities that execute user-defined Task code.

All user I/O and Python execution happens here rather than inside Workflows so
Temporal replay determinism is never violated.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Callable, Generator, Mapping, Sequence
from concurrent.futures import Executor
import contextlib
import contextvars
import functools
import inspect
from typing import Any

from temporalio import activity
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from gooigi.codec import is_module_allowed
from gooigi.models import RunResult
from gooigi.spec import TaskSpec
from gooigi.task import (
    _UNSET,
    Target,
    Task,
    _iter_targets,
    _maybe_await,
    _targets_complete,
    _targets_complete_async,
    _targets_have_async_check,
    bind_progress_context,
    resolve_task_outputs,
)

_GENERATOR_EXHAUSTED = object()


async def _run_sync[T](
    executor: Executor | None,
    fn: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> T:
    """Run ``fn`` in ``executor`` (or default thread pool), preserving ``contextvars``."""
    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()
    call = functools.partial(ctx.run, fn, *args, **kwargs)
    return await loop.run_in_executor(executor, call)


def _normalize_tasks(value: Any) -> list[TaskSpec]:
    """Normalize a single Task, list/tuple, or mapping of Tasks into TaskSpecs."""
    if value is None:
        return []
    if isinstance(value, Task):
        return [TaskSpec.from_task(value)]
    if isinstance(value, Mapping):
        items = list(value.values())
    elif isinstance(value, (list, tuple)):
        items = list(value)
    else:
        raise TypeError(
            "Expected Task, Sequence[Task], or Mapping[str, Task], "
            f"got {type(value).__name__}"
        )

    specs: list[TaskSpec] = []
    for item in items:
        if not isinstance(item, Task):
            raise TypeError(
                f"Expected Task in dependency collection, got {type(item).__name__}"
            )
        specs.append(TaskSpec.from_task(item))
    return specs


async def _check_task_complete(
    task: Task,
    effective_version: str | None = None,
    *,
    executor: Executor | None = None,
) -> bool:
    """Evaluate completion for ``task``, supporting both sync and async overrides."""
    if type(task).complete_for_version is not Task.complete_for_version:
        if inspect.iscoroutinefunction(task.complete_for_version):
            return bool(await task.complete_for_version(effective_version))
        res = await _run_sync(executor, task.complete_for_version, effective_version)
        return bool(await _maybe_await(res))

    if effective_version is None and type(task).complete is not Task.complete:
        if inspect.iscoroutinefunction(task.complete):
            return bool(await task.complete())
        res = await _run_sync(executor, task.complete)
        return bool(await _maybe_await(res))

    output = await _run_sync(executor, task.output)
    if _targets_have_async_check(output, effective_version):
        return await _targets_complete_async(output, effective_version)
    return await _run_sync(executor, _targets_complete, output, effective_version)


def _ensure_targets_support_versioning(
    task: Task, output: Any, spec: TaskSpec, effective_version: str
) -> None:
    """Fail fast with a clear error if a versioned task uses an unversioned custom Target."""
    if (
        type(task).complete_for_version is not Task.complete_for_version
        or type(task).record_output_version is not Task.record_output_version
    ):
        return
    for target in _iter_targets(output):
        target_cls = type(target)
        missing_match = target_cls.version_matches is Target.version_matches
        missing_record = target_cls.record_version is Target.record_version
        if missing_match or missing_record:
            raise ApplicationError(
                f"Task {spec.display_name()} has effective_version {effective_version!r}, "
                f"but output target {target_cls.__name__} does not implement "
                "version_matches() and record_version(). Implement both methods on "
                f"{target_cls.__name__} (or use LocalTarget/FsspecTarget), or override "
                "complete_for_version()/record_output_version() on the task.",
                type="UnversionedTargetError",
                non_retryable=True,
            )


async def _record_task_output_version(
    task: Task,
    version: str,
    *,
    executor: Executor | None = None,
) -> None:
    """Record ``version`` metadata onto outputs, supporting sync and async targets."""
    if type(task).record_output_version is not Task.record_output_version:
        if inspect.iscoroutinefunction(task.record_output_version):
            await task.record_output_version(version)
            return
        res = await _run_sync(executor, task.record_output_version, version)
        await _maybe_await(res)
        return

    output = await _run_sync(executor, task.output)
    for target in _iter_targets(output):
        if inspect.iscoroutinefunction(target.record_version):
            await target.record_version(version)
        else:
            res = await _run_sync(executor, target.record_version, version)
            await _maybe_await(res)


def _advance_generator(gen: Generator[Any, Any, Any], send_value: Any) -> Any:
    try:
        return gen.send(send_value)
    except StopIteration:
        return _GENERATOR_EXHAUSTED


async def _drive_sync_generator(
    gen: Generator[Any, Any, Any],
    resolved_set: set[str],
    status_state: dict[str, Any],
    *,
    executor: Executor | None = None,
) -> RunResult:
    try:
        send_value: Any = None
        while True:
            yielded = await _run_sync(executor, _advance_generator, gen, send_value)
            if yielded is _GENERATOR_EXHAUSTED:
                return RunResult(done=True)

            dep_specs = _normalize_tasks(yielded)
            if not dep_specs or all(d.task_id() in resolved_set for d in dep_specs):
                send_value = resolve_task_outputs(yielded)
                continue

            return RunResult(
                done=False,
                yielded_deps=dep_specs,
                progress=dict(status_state) if status_state else None,
            )
    finally:
        await _run_sync(executor, gen.close)


async def _drive_async_generator(
    agen: AsyncGenerator[Any, Any],
    resolved_set: set[str],
    status_state: dict[str, Any],
) -> RunResult:
    try:
        send_value: Any = None
        while True:
            try:
                yielded = await agen.asend(send_value)
            except StopAsyncIteration:
                return RunResult(done=True)

            dep_specs = _normalize_tasks(yielded)
            if not dep_specs or all(d.task_id() in resolved_set for d in dep_specs):
                send_value = resolve_task_outputs(yielded)
                continue

            return RunResult(
                done=False,
                yielded_deps=dep_specs,
                progress=dict(status_state) if status_state else None,
            )
    finally:
        await agen.aclose()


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


class GooigiActivities:
    """Class-based Temporal Activity bundle for executing Gooigi tasks."""

    def __init__(
        self,
        client: Client,
        heartbeat_interval_seconds: float = 5.0,
        *,
        activity_executor: Executor | None = None,
        allowed_modules: Sequence[str] | None = None,
    ) -> None:
        self.client = client
        self.heartbeat_interval_seconds = heartbeat_interval_seconds
        self._executor = activity_executor
        self._allowed_modules: tuple[str, ...] | None = (
            tuple(allowed_modules) if allowed_modules is not None else None
        )

    def _ensure_module_allowed(self, spec: TaskSpec) -> None:
        if not is_module_allowed(spec.module, self._allowed_modules):
            raise ApplicationError(
                f"Module {spec.module!r} is not permitted by worker allowed_modules.",
                type="ModuleNotAllowedError",
                non_retryable=True,
            )

    @activity.defn
    async def is_complete(
        self, spec: TaskSpec, effective_version: str | None = None
    ) -> bool:
        """Check whether ``spec`` is already complete (and matches ``effective_version``)."""
        self._ensure_module_allowed(spec)
        task = await _run_sync(self._executor, spec.instantiate)
        return await _check_task_complete(
            task, effective_version, executor=self._executor
        )

    @activity.defn
    async def requires(self, spec: TaskSpec) -> list[TaskSpec]:
        """Evaluate ``task.requires()`` and return serialized dependency specs."""
        self._ensure_module_allowed(spec)
        task = await _run_sync(self._executor, spec.instantiate)
        if inspect.iscoroutinefunction(task.requires):
            raw = await task.requires()
        else:
            raw = await _run_sync(self._executor, task.requires)
            if inspect.isawaitable(raw):
                raw = await raw
        return _normalize_tasks(raw)

    @activity.defn
    async def run(
        self,
        spec: TaskSpec,
        effective_version: str | None = None,
        resolved_dep_ids: list[str] | None = None,
        prior_progress: dict[str, Any] | None = None,
    ) -> RunResult:
        """Execute ``task.run()``, supporting sync/async methods, dynamic ``yield``,
        checkpoints, versioning, and post-run completion verification.
        """
        self._ensure_module_allowed(spec)
        task = await _run_sync(self._executor, spec.instantiate)
        # Fail fast if a task under cascading versioning uses a custom Target
        # that does not implement version_matches() / record_version().
        if effective_version is not None:
            initial_output = await _run_sync(self._executor, task.output)
            _ensure_targets_support_versioning(
                task, initial_output, spec, effective_version
            )

        # Version-aware idempotency guard: skip re-running if output already matches.
        if await _check_task_complete(task, effective_version, executor=self._executor):
            return RunResult(done=True)

        info = activity.info()
        loop = asyncio.get_running_loop()
        act_ctx = contextvars.copy_context()

        status_state: dict[str, Any] = {}
        if prior_progress:
            status_state.update(prior_progress)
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
            try:
                running_loop = asyncio.get_running_loop()
            except RuntimeError:
                running_loop = None
            if running_loop is loop:
                act_ctx.run(activity.heartbeat, payload)
            else:
                loop.call_soon_threadsafe(act_ctx.run, activity.heartbeat, payload)

        def _read_progress() -> dict[str, Any] | None:
            return dict(status_state) if status_state else None

        resolved_set = set(resolved_dep_ids or ())
        heartbeat_task: asyncio.Task[None] | None = None
        if spec.config.auto_heartbeat:
            heartbeat_task = asyncio.create_task(
                _heartbeat_loop(self.heartbeat_interval_seconds, status_state)
            )
        try:
            with bind_progress_context(_on_progress, _read_progress):
                if inspect.isasyncgenfunction(task.run):
                    run_result = await _drive_async_generator(
                        task.run(), resolved_set, status_state
                    )
                elif inspect.iscoroutinefunction(task.run):
                    result = await task.run()
                    if inspect.isasyncgen(result):
                        run_result = await _drive_async_generator(
                            result, resolved_set, status_state
                        )
                    elif inspect.isgenerator(result):
                        run_result = await _drive_sync_generator(
                            result,
                            resolved_set,
                            status_state,
                            executor=self._executor,
                        )
                    else:
                        run_result = RunResult(done=True)
                else:
                    result = await _run_sync(self._executor, task.run)
                    if inspect.isasyncgen(result):
                        run_result = await _drive_async_generator(
                            result, resolved_set, status_state
                        )
                    elif inspect.isawaitable(result):
                        await result
                        run_result = RunResult(done=True)
                    elif inspect.isgenerator(result):
                        run_result = await _drive_sync_generator(
                            result,
                            resolved_set,
                            status_state,
                            executor=self._executor,
                        )
                    else:
                        run_result = RunResult(done=True)

            if run_result.done:
                declared_output = await _run_sync(self._executor, task.output)
                # Verify outputs exist BEFORE writing version sidecars so a task
                # that forgot to write its output never leaves orphan metadata.
                if (
                    spec.config.verify_complete
                    and declared_output is not None
                    and type(task).complete_for_version is Task.complete_for_version
                    and not await _check_task_complete(
                        task, None, executor=self._executor
                    )
                ):
                    raise ApplicationError(
                        f"Task {spec.display_name()} finished run() but its output target is not complete.",
                        type="IncompleteTargetError",
                        non_retryable=True,
                    )
                if effective_version is not None:
                    await _record_task_output_version(
                        task, effective_version, executor=self._executor
                    )
                if (
                    spec.config.verify_complete
                    and declared_output is not None
                    and (
                        effective_version is not None
                        or type(task).complete_for_version
                        is not Task.complete_for_version
                    )
                    and not await _check_task_complete(
                        task, effective_version, executor=self._executor
                    )
                ):
                    raise ApplicationError(
                        f"Task {spec.display_name()} finished run() but its output target is not complete.",
                        type="IncompleteTargetError",
                        non_retryable=True,
                    )
            return run_result
        finally:
            if heartbeat_task is not None:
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
            while True:
                handle = self.client.get_workflow_handle(resource_manager_id)
                try:
                    acquired = await handle.execute_update(
                        "acquire", args=[lease_id, req]
                    )
                except RPCError as err:
                    if err.status == RPCStatusCode.NOT_FOUND:
                        raise ApplicationError(
                            f"ResourceManagerWorkflow {resource_manager_id!r} was not found. "
                            "Start it with ensure_resource_manager() or pass --resource.",
                            type="ResourceManagerNotFound",
                            non_retryable=True,
                        ) from err
                    raise
                except WorkflowUpdateFailedError as err:
                    detail = str(err.cause) if err.cause else str(err)
                    err_type = (
                        err.cause.type
                        if isinstance(err.cause, ApplicationError) and err.cause.type
                        else "InvalidResourceRequest"
                    )
                    raise ApplicationError(
                        detail,
                        type=err_type,
                        non_retryable=True,
                    ) from err
                if acquired is False:
                    # ResourceManagerWorkflow is rotating via Continue-As-New; retry cleanly.
                    await asyncio.sleep(0.15)
                    continue
                return
        finally:
            heartbeat_task.cancel()
            with contextlib.suppress(asyncio.CancelledError):
                await heartbeat_task

    @activity.defn
    async def renew_resource_lease(
        self,
        resource_manager_id: str,
        lease_id: str,
    ) -> bool:
        """Renew an active lease via ``ResourceManagerWorkflow.renew_lease``.

        Returns ``True`` if the lease is still held and was renewed, or ``False``
        if the lease expired, was revoked, or the resource manager is missing.
        """
        handle = self.client.get_workflow_handle(resource_manager_id)
        try:
            renewed: bool = await handle.execute_update("renew_lease", args=[lease_id])
            return bool(renewed)
        except RPCError as err:
            if err.status == RPCStatusCode.NOT_FOUND:
                return False
            raise
        except WorkflowUpdateFailedError:
            return False
