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
import logging
import threading
import time
from typing import Any

from temporalio import activity
from temporalio.client import Client, WorkflowUpdateFailedError
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from gooigi.codec import apply_task_config_override, is_module_allowed
from gooigi.models import RunResult
from gooigi.spec import TaskSpec
from gooigi.task import (
    _UNSET,
    ProgressReaderCallback,
    ProgressUpdateCallback,
    Target,
    Task,
    WrapperTask,
    _iter_targets,
    _maybe_await,
    _targets_complete,
    _targets_complete_async,
    _targets_have_async_check,
    bind_progress_context,
    resolve_task_outputs,
)

_GENERATOR_EXHAUSTED = object()
_logger = logging.getLogger(__name__)


async def _run_sync[T](
    executor: Executor | None,
    fn: Callable[..., T],
    *args: Any,
    **kwargs: Any,
) -> T:
    """Run `fn` in `executor` (or default thread pool), preserving `contextvars`."""
    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()
    call = functools.partial(ctx.run, fn, *args, **kwargs)
    return await loop.run_in_executor(executor, call)


def _normalize_tasks(value: Any) -> list[TaskSpec]:
    """Recursively normalize a Task or nested lists/tuples/mappings of Tasks into TaskSpecs."""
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
        if isinstance(item, Task):
            specs.append(TaskSpec.from_task(item))
        elif isinstance(item, (list, tuple, Mapping)):
            specs.extend(_normalize_tasks(item))
        else:
            raise TypeError(
                f"Expected Task in dependency collection, got {type(item).__name__}"
            )
    return specs


async def _check_task_complete(
    task: Task,
    effective_version: str | None = None,
    *,
    executor: Executor | None = None,
) -> bool:
    """Evaluate completion for `task`, supporting both sync and async overrides."""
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
    """Record `version` metadata onto outputs, supporting sync and async targets."""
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


def _evaluate_yielded_wave(
    yielded: Any,
    resolved_set: set[str],
    read_status: ProgressReaderCallback,
) -> tuple[bool, Any]:
    """Check whether yielded dependencies are already resolved.

    Returns `(should_continue, send_value_or_run_result)`: when all yielded
    dependencies are in `resolved_set`, returns `(True, resolved_outputs)`;
    otherwise returns `(False, RunResult(done=False, ...))`.
    """
    dep_specs = _normalize_tasks(yielded)
    if not dep_specs or all(d.task_id() in resolved_set for d in dep_specs):
        return True, resolve_task_outputs(yielded)
    return (
        False,
        RunResult(
            done=False,
            yielded_deps=dep_specs,
            progress=read_status(),
        ),
    )


async def _drive_sync_generator(
    gen: Generator[Any, Any, Any],
    resolved_set: set[str],
    read_status: ProgressReaderCallback,
    *,
    executor: Executor | None = None,
) -> RunResult:
    try:
        send_value: Any = None
        while True:
            yielded = await _run_sync(executor, _advance_generator, gen, send_value)
            if yielded is _GENERATOR_EXHAUSTED:
                return RunResult(done=True)
            should_continue, payload = _evaluate_yielded_wave(
                yielded, resolved_set, read_status
            )
            if should_continue:
                send_value = payload
                continue
            return payload  # type: ignore[no-any-return]
    finally:
        await _run_sync(executor, gen.close)


async def _drive_async_generator(
    agen: AsyncGenerator[Any, Any],
    resolved_set: set[str],
    read_status: ProgressReaderCallback,
) -> RunResult:
    try:
        send_value: Any = None
        while True:
            try:
                yielded = await agen.asend(send_value)
            except StopAsyncIteration:
                return RunResult(done=True)
            should_continue, payload = _evaluate_yielded_wave(
                yielded, resolved_set, read_status
            )
            if should_continue:
                send_value = payload
                continue
            return payload  # type: ignore[no-any-return]
    finally:
        await agen.aclose()


async def _heartbeat_loop(
    interval_seconds: float,
    read_status: ProgressReaderCallback | None = None,
) -> None:
    """Periodically heartbeat the active Temporal Activity until cancelled."""
    while True:
        await asyncio.sleep(interval_seconds)
        payload = read_status() if read_status is not None else None
        if payload:
            activity.heartbeat(payload)
        else:
            activity.heartbeat()


def _make_progress_tracker(
    prior_progress: dict[str, Any] | None,
    info: activity.Info,
    loop: asyncio.AbstractEventLoop,
    act_ctx: contextvars.Context,
) -> tuple[ProgressUpdateCallback, ProgressReaderCallback]:
    """Create thread-safe progress/checkpoint update and reader callbacks."""
    status_lock = threading.Lock()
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
        with status_lock:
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
        with status_lock:
            return dict(status_state) if status_state else None

    return _on_progress, _read_progress


class GooigiActivities:
    """Class-based Temporal Activity bundle for executing Gooigi tasks.

    Args:
        client: Connected Temporal `Client` used for resource-manager updates.
        heartbeat_interval_seconds: Interval in seconds between automatic
            background heartbeats (default `5.0`).
        activity_executor: Optional `concurrent.futures.Executor` for running
            synchronous task methods.
        allowed_modules: Optional sequence of permitted Python module prefixes.
            When set, tasks outside these prefixes fail with non-retryable
            `ModuleNotAllowedError`.
    """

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

    async def _invoke_task_run(
        self,
        task: Task,
        resolved_set: set[str],
        read_progress: ProgressReaderCallback,
    ) -> RunResult:
        """Dispatch sync, coroutine, generator, and async-generator `task.run()` implementations."""
        if inspect.isasyncgenfunction(task.run):
            return await _drive_async_generator(task.run(), resolved_set, read_progress)

        if inspect.iscoroutinefunction(task.run):
            result: Any = await task.run()
        else:
            result = await _run_sync(self._executor, task.run)
            if inspect.isawaitable(result):
                await result
                return RunResult(done=True)

        if inspect.isasyncgen(result):
            return await _drive_async_generator(result, resolved_set, read_progress)
        if inspect.isgenerator(result):
            return await _drive_sync_generator(
                result, resolved_set, read_progress, executor=self._executor
            )
        return RunResult(done=True)

    async def _verify_and_record_output(
        self,
        task: Task,
        spec: TaskSpec,
        effective_version: str | None,
    ) -> None:
        """Verify declared outputs exist and stamp cascading version metadata."""
        declared_output = await _run_sync(self._executor, task.output)
        has_custom_complete = type(task).complete is not Task.complete
        has_custom_version_check = (
            type(task).complete_for_version is not Task.complete_for_version
        )
        should_verify = (
            spec.config.verify_complete
            and not isinstance(task, WrapperTask)
            and (
                declared_output is not None
                or has_custom_complete
                or has_custom_version_check
            )
        )
        incomplete_detail = (
            "its output target is not complete."
            if declared_output is not None
            else "complete() still returned False."
        )

        # Verify outputs exist BEFORE writing version sidecars so a task that
        # forgot to write its output never leaves orphan metadata behind.
        if (
            should_verify
            and not has_custom_version_check
            and not await _check_task_complete(task, None, executor=self._executor)
        ):
            raise ApplicationError(
                f"Task {spec.display_name()} finished run() but {incomplete_detail}",
                type="IncompleteTargetError",
                non_retryable=True,
            )

        if effective_version is not None:
            await _record_task_output_version(
                task, effective_version, executor=self._executor
            )

        if (
            should_verify
            and (effective_version is not None or has_custom_version_check)
            and not await _check_task_complete(
                task, effective_version, executor=self._executor
            )
        ):
            raise ApplicationError(
                f"Task {spec.display_name()} finished run() but {incomplete_detail}",
                type="IncompleteTargetError",
                non_retryable=True,
            )

    @activity.defn
    async def resolve_spec(
        self,
        spec: TaskSpec,
        config_override: dict[str, Any] | None = None,
    ) -> TaskSpec:
        """Hydrate a remote `TaskSpec` on the worker with real class `TaskConfig` and field metadata."""
        self._ensure_module_allowed(spec)
        task = await _run_sync(self._executor, spec.instantiate)
        resolved = TaskSpec.from_task(task)
        if config_override:
            resolved = TaskSpec(
                module=resolved.module,
                class_name=resolved.class_name,
                params=resolved.params,
                config=apply_task_config_override(
                    config_override, base=resolved.config
                ),
                insignificant_params=list(resolved.insignificant_params),
            )
        return resolved

    @activity.defn
    async def is_complete(
        self, spec: TaskSpec, effective_version: str | None = None
    ) -> bool:
        """Check whether `spec` is already complete (and matches `effective_version`)."""
        self._ensure_module_allowed(spec)
        started = time.monotonic()
        task = await _run_sync(self._executor, spec.instantiate)
        result = await _check_task_complete(
            task, effective_version, executor=self._executor
        )
        _logger.debug(
            "is_complete task_id=%s complete=%s duration_s=%.3f",
            spec.task_id(),
            result,
            time.monotonic() - started,
        )
        return result

    @activity.defn
    async def requires(self, spec: TaskSpec) -> list[TaskSpec]:
        """Evaluate `task.requires()` and return serialized dependency specs."""
        self._ensure_module_allowed(spec)
        started = time.monotonic()
        task = await _run_sync(self._executor, spec.instantiate)
        if inspect.iscoroutinefunction(task.requires):
            raw = await task.requires()
        else:
            raw = await _run_sync(self._executor, task.requires)
            if inspect.isawaitable(raw):
                raw = await raw
        deps = _normalize_tasks(raw)
        _logger.debug(
            "requires task_id=%s dep_count=%d duration_s=%.3f",
            spec.task_id(),
            len(deps),
            time.monotonic() - started,
        )
        return deps

    @activity.defn
    async def run(
        self,
        spec: TaskSpec,
        effective_version: str | None = None,
        resolved_dep_ids: list[str] | None = None,
        prior_progress: dict[str, Any] | None = None,
    ) -> RunResult:
        """Execute `task.run()` with sync/async, dynamic `yield`, checkpoint, and versioning support."""
        self._ensure_module_allowed(spec)
        started = time.monotonic()
        info = activity.info()
        task_id = spec.task_id()
        _logger.info(
            "Task start task_id=%s workflow_id=%s attempt=%d task_queue=%s",
            task_id,
            info.workflow_id,
            info.attempt,
            info.task_queue,
        )
        task = await _run_sync(self._executor, spec.instantiate)
        if effective_version is not None:
            initial_output = await _run_sync(self._executor, task.output)
            _ensure_targets_support_versioning(
                task, initial_output, spec, effective_version
            )

        if await _check_task_complete(task, effective_version, executor=self._executor):
            _logger.info(
                "Task skipped (already complete) task_id=%s workflow_id=%s duration_s=%.3f",
                task_id,
                info.workflow_id,
                time.monotonic() - started,
            )
            return RunResult(done=True)

        on_progress, read_progress = _make_progress_tracker(
            prior_progress,
            info,
            asyncio.get_running_loop(),
            contextvars.copy_context(),
        )
        cancel_event = threading.Event()
        resolved_set = set(resolved_dep_ids or ())
        heartbeat_task: asyncio.Task[None] | None = None
        if spec.config.auto_heartbeat:
            heartbeat_task = asyncio.create_task(
                _heartbeat_loop(self.heartbeat_interval_seconds, read_progress)
            )

        try:
            with bind_progress_context(
                on_progress, read_progress, cancel_event=cancel_event
            ):
                run_result = await self._invoke_task_run(
                    task, resolved_set, read_progress
                )

            if run_result.done:
                await self._verify_and_record_output(task, spec, effective_version)

            elapsed = time.monotonic() - started
            if run_result.done:
                _logger.info(
                    "Task succeeded task_id=%s workflow_id=%s attempt=%d duration_s=%.3f",
                    task_id,
                    info.workflow_id,
                    info.attempt,
                    elapsed,
                )
            else:
                _logger.info(
                    "Task yielded dynamic deps task_id=%s workflow_id=%s dep_count=%d duration_s=%.3f",
                    task_id,
                    info.workflow_id,
                    len(run_result.yielded_deps),
                    elapsed,
                )
            return run_result
        except asyncio.CancelledError:
            cancel_event.set()
            _logger.warning(
                "Task cancelled task_id=%s workflow_id=%s attempt=%d duration_s=%.3f",
                task_id,
                info.workflow_id,
                info.attempt,
                time.monotonic() - started,
            )
            raise
        except Exception as err:
            _logger.warning(
                "Task failed task_id=%s workflow_id=%s attempt=%d error_type=%s duration_s=%.3f",
                task_id,
                info.workflow_id,
                info.attempt,
                type(err).__name__,
                time.monotonic() - started,
            )
            raise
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
    ) -> float | None:
        """Acquire logical resources from `ResourceManagerWorkflow` with heartbeating.

        Returns the manager's configured `lease_ttl_seconds` (or `None` if TTL
        is disabled) so `DAGWorkflow` can ensure its lease renewal interval is
        strictly shorter than the active lease TTL.
        """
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
                try:
                    state: Any = await handle.query("get_state")
                    raw_ttl = (
                        state.get("lease_ttl_seconds")
                        if isinstance(state, Mapping)
                        else getattr(state, "lease_ttl_seconds", None)
                    )
                    return float(raw_ttl) if isinstance(raw_ttl, (int, float)) else None
                except Exception:
                    return None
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
        """Renew an active lease via `ResourceManagerWorkflow.renew_lease`.

        Returns `True` if the lease is still held and was renewed, or `False` if
        the lease expired, was revoked, or the resource manager is missing.
        Transient update errors are re-raised so Temporal retries them rather
        than falsely killing an active task.
        """
        handle = self.client.get_workflow_handle(resource_manager_id)
        try:
            renewed: bool = await handle.execute_update("renew_lease", args=[lease_id])
            return bool(renewed)
        except RPCError as err:
            if err.status == RPCStatusCode.NOT_FOUND:
                return False
            raise
        except WorkflowUpdateFailedError as err:
            if isinstance(err.cause, ApplicationError) and err.cause.non_retryable:
                return False
            raise
