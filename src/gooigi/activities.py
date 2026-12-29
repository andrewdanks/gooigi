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
from datetime import timedelta
import functools
import importlib
import inspect
import logging
import os
import random
import threading
import time
from typing import Any
import weakref

from temporalio import activity
from temporalio.client import (
    Client,
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowUpdateFailedError,
)
from temporalio.common import MetricCounter, MetricHistogramTimedelta
from temporalio.exceptions import ApplicationError
from temporalio.service import RPCError, RPCStatusCode

from gooigi._formatting import coerce_execution_summary
from gooigi.codec import (
    apply_task_config_override,
    instantiate_task_class,
    is_module_allowed,
)
from gooigi.models import ExecutionSummary, RunResult, TaskOutcome, TaskStatus
from gooigi.spec import TaskSpec
from gooigi.task import (
    _UNSET,
    ExternalTask,
    ProgressReaderCallback,
    ProgressUpdateCallback,
    Task,
    TaskContext,
    WrapperTask,
    _maybe_await,
    _targets_complete,
    _targets_complete_async,
    _targets_have_async_check,
    bind_progress_context,
    resolve_task_outputs,
)

_GENERATOR_EXHAUSTED = object()
_logger = logging.getLogger(__name__)


def _effective_heartbeat_interval(
    configured_interval: float, info: activity.Info
) -> float:
    """Clamp the background heartbeat interval safely below the activity heartbeat timeout."""
    hb_timeout = info.heartbeat_timeout
    if hb_timeout is not None and hb_timeout.total_seconds() > 0:
        return min(configured_interval, max(0.05, hb_timeout.total_seconds() / 3.0))
    return configured_interval


class _ZombieThreadTracker:
    """Thread-safe tracker for cancelled sync activity threads still running in an executor."""

    def __init__(self) -> None:
        self._lock = threading.Lock()
        self._active: set[threading.Event] = set()

    def mark_zombie(self, done_event: threading.Event) -> None:
        with self._lock:
            if not done_event.is_set():
                self._active.add(done_event)

    def finish(self, done_event: threading.Event) -> None:
        with self._lock:
            done_event.set()
            self._active.discard(done_event)

    @property
    def count(self) -> int:
        with self._lock:
            return len(self._active)


async def _run_sync[T](
    executor: Executor | None,
    fn: Callable[..., T],
    *args: Any,
    zombie_tracker: _ZombieThreadTracker | None = None,
    **kwargs: Any,
) -> T:
    """Run `fn` in `executor` (or default thread pool), preserving `contextvars`."""
    loop = asyncio.get_running_loop()
    ctx = contextvars.copy_context()
    if zombie_tracker is None:
        call = functools.partial(ctx.run, fn, *args, **kwargs)
        return await loop.run_in_executor(executor, call)

    done_event = threading.Event()

    def _wrapped() -> T:
        try:
            return ctx.run(fn, *args, **kwargs)
        finally:
            zombie_tracker.finish(done_event)

    try:
        return await loop.run_in_executor(executor, _wrapped)
    except asyncio.CancelledError:
        zombie_tracker.mark_zombie(done_event)
        raise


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
    *,
    executor: Executor | None = None,
) -> bool:
    """Evaluate completion for `task`, supporting both sync and async overrides."""
    if type(task).complete is not Task.complete:
        if inspect.iscoroutinefunction(task.complete):
            return bool(await task.complete())
        res = await _run_sync(executor, task.complete)
        return bool(await _maybe_await(res))

    output = await _run_sync(executor, task.output)
    if _targets_have_async_check(output):
        return await _targets_complete_async(output)
    return await _run_sync(executor, _targets_complete, output)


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
    if not dep_specs or all(
        d.task_id() in resolved_set or d.task_id(digest_length=12) in resolved_set
        for d in dep_specs
    ):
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
    zombie_tracker: _ZombieThreadTracker | None = None,
) -> RunResult:
    try:
        send_value: Any = None
        while True:
            yielded = await _run_sync(
                executor,
                _advance_generator,
                gen,
                send_value,
                zombie_tracker=zombie_tracker,
            )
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


def _parse_wave_from_activity_id(activity_id: str) -> int:
    if "#w" in activity_id:
        suffix = activity_id.rsplit("#w", 1)[-1]
        try:
            return max(0, int(suffix))
        except ValueError:
            return 0
    return 0


def _is_final_attempt_for_error(
    err: BaseException,
    info: activity.Info,
    spec: TaskSpec,
) -> bool:
    """Return `True` if Temporal will NOT retry this activity after `err`."""
    if isinstance(err, ApplicationError) and err.non_retryable:
        return True
    non_retryable: set[str] = set(spec.config.non_retryable_error_types)
    if info.retry_policy and info.retry_policy.non_retryable_error_types:
        non_retryable.update(info.retry_policy.non_retryable_error_types)
    if type(err).__name__ in non_retryable:
        return True
    if isinstance(err, ApplicationError) and err.type and err.type in non_retryable:
        return True

    max_attempts: int | None = None
    if info.retry_policy is not None:
        max_attempts = info.retry_policy.maximum_attempts
    elif spec.config.max_attempts is not None:
        max_attempts = spec.config.max_attempts
    # In Temporal RetryPolicy, maximum_attempts == 0 means unlimited retries.
    if max_attempts is not None and max_attempts > 0:
        return info.attempt >= max_attempts
    return False


def _make_progress_tracker(
    prior_progress: dict[str, Any] | None,
    info: activity.Info,
    loop: asyncio.AbstractEventLoop,
    act_ctx: contextvars.Context,
    activity_ended: threading.Event,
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

    def _safe_heartbeat(payload: dict[str, Any]) -> None:
        if activity_ended.is_set():
            return
        with contextlib.suppress(RuntimeError):
            act_ctx.run(activity.heartbeat, payload)

    def _on_progress(
        message: str | None, percentage: float | None, checkpoint: Any
    ) -> None:
        if activity_ended.is_set():
            return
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
            _safe_heartbeat(payload)
        else:
            with contextlib.suppress(RuntimeError):
                loop.call_soon_threadsafe(_safe_heartbeat, payload)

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
        self._metric_meter_ref: weakref.ReferenceType[Any] | None = None
        self._metric_meter_strong: Any = None
        self._run_attempts_counter: MetricCounter | None = None
        self._run_duration_histogram: MetricHistogramTimedelta | None = None
        self._zombies = _ZombieThreadTracker()

    @property
    def zombie_sync_threads(self) -> int:
        """Number of cancelled/timed-out sync activity threads still occupying the executor."""
        return self._zombies.count

    def is_thread_pool_saturated(self) -> bool:
        """Return ``True`` when leaked zombie sync threads fill the worker executor."""
        executor = self._executor
        if executor is None:
            with contextlib.suppress(RuntimeError):
                executor = getattr(
                    asyncio.get_running_loop(), "_default_executor", None
                )
        max_workers = getattr(executor, "_max_workers", None)
        if not isinstance(max_workers, int) or max_workers <= 0:
            max_workers = min(32, (os.cpu_count() or 1) + 4)
        return self._zombies.count >= max_workers

    def _record_run_metrics(
        self, spec: TaskSpec, outcome: str, elapsed_seconds: float
    ) -> None:
        """Record per-task-class attempt count and duration on cached Temporal metric instruments."""
        meter = activity.metric_meter()
        cached_meter = (
            self._metric_meter_ref()
            if self._metric_meter_ref is not None
            else self._metric_meter_strong
        )
        if (
            cached_meter is not meter
            or self._run_attempts_counter is None
            or self._run_duration_histogram is None
        ):
            try:
                self._metric_meter_ref = weakref.ref(meter)
                self._metric_meter_strong = None
            except TypeError:
                self._metric_meter_ref = None
                self._metric_meter_strong = meter
            self._run_attempts_counter = meter.create_counter(
                "gooigi_task_run_attempts",
                description="Count of Gooigi task run() activity attempts by task class and outcome",
            )
            self._run_duration_histogram = meter.create_histogram_timedelta(
                "gooigi_task_run_duration",
                description="Duration of Gooigi task run() activity attempts by task class and outcome",
                unit="duration",
            )
        attrs = {
            "task_class": f"{spec.module}.{spec.class_name}",
            "outcome": outcome,
        }
        self._run_attempts_counter.add(1, additional_attributes=attrs)
        self._run_duration_histogram.record(
            timedelta(seconds=max(0.0, elapsed_seconds)),
            additional_attributes=attrs,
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
            result = await _run_sync(
                self._executor, task.run, zombie_tracker=self._zombies
            )
            if inspect.isawaitable(result):
                await result
                return RunResult(done=True)

        if inspect.isasyncgen(result):
            return await _drive_async_generator(result, resolved_set, read_progress)
        if inspect.isgenerator(result):
            return await _drive_sync_generator(
                result,
                resolved_set,
                read_progress,
                executor=self._executor,
                zombie_tracker=self._zombies,
            )
        return RunResult(done=True)

    async def _verify_output(
        self,
        task: Task,
        spec: TaskSpec,
    ) -> None:
        """Verify declared outputs (or custom complete()) after run() finishes."""
        declared_output = await _run_sync(self._executor, task.output)
        has_custom_complete = type(task).complete is not Task.complete
        should_verify = (
            spec.config.verify_complete
            and not isinstance(task, WrapperTask)
            and (declared_output is not None or has_custom_complete)
        )
        if not should_verify:
            return
        if not await _check_task_complete(task, executor=self._executor):
            incomplete_detail = (
                "its output target is not complete."
                if declared_output is not None
                else "complete() still returned False."
            )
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

        def _hydrate() -> Task:
            mod = importlib.import_module(spec.module)
            task_cls = getattr(mod, spec.class_name)
            return instantiate_task_class(task_cls, spec.params, config=None)

        task = await _run_sync(self._executor, _hydrate)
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
                is_external=resolved.is_external,
                has_on_timeout=resolved.has_on_timeout,
            )
        return resolved

    @activity.defn
    async def is_complete(self, spec: TaskSpec) -> bool:
        """Check whether `spec` is already complete."""
        self._ensure_module_allowed(spec)
        started = time.monotonic()
        task = await _run_sync(self._executor, spec.instantiate)
        result = await _check_task_complete(task, executor=self._executor)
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

    async def _invoke_hook(
        self,
        task: Task,
        hook_name: str,
        spec: TaskSpec,
        *args: Any,
    ) -> None:
        """Invoke an optional sync/async lifecycle hook, logging without masking task results."""
        hook = getattr(task, hook_name, None)
        if not callable(hook):
            return
        # Fast-path skip unoverridden base Task hooks.
        base_hook = getattr(Task, hook_name, None)
        if getattr(type(task), hook_name, None) is base_hook:
            return
        try:
            if inspect.iscoroutinefunction(hook):
                await hook(*args)
            else:
                res = await _run_sync(self._executor, hook, *args)
                if inspect.isawaitable(res):
                    await res
        except Exception as hook_err:
            _logger.warning(
                "Task hook %s failed for %s: %s: %s",
                hook_name,
                spec.task_id(),
                type(hook_err).__name__,
                hook_err,
            )

    @activity.defn
    async def run(
        self,
        spec: TaskSpec,
        resolved_dep_ids: list[str] | None = None,
        prior_progress: dict[str, Any] | None = None,
        force: bool = False,
    ) -> RunResult:
        """Execute `task.run()` with sync/async, dynamic `yield`, hooks, and checkpoint support."""
        raw_spec: Any = spec
        if not isinstance(raw_spec, TaskSpec):
            coerced = TaskSpec.from_dict(raw_spec)
            if coerced is None:
                raise ApplicationError(
                    f"Invalid TaskSpec payload passed to run activity: {type(raw_spec).__name__}",
                    type="InvalidTaskSpec",
                    non_retryable=True,
                )
            spec = coerced
        self._ensure_module_allowed(spec)
        started = time.monotonic()
        info = activity.info()
        task_id = spec.task_id()
        _logger.info(
            "Task start task_id=%s workflow_id=%s attempt=%d task_queue=%s force=%s",
            task_id,
            info.workflow_id,
            info.attempt,
            info.task_queue,
            force,
        )
        task = await _run_sync(self._executor, spec.instantiate)
        # ExternalTask outputs are produced externally; never force-run them if already present.
        if (not force or isinstance(task, ExternalTask)) and await _check_task_complete(
            task, executor=self._executor
        ):
            elapsed = time.monotonic() - started
            self._record_run_metrics(spec, "skipped", elapsed)
            _logger.info(
                "Task skipped (already complete) task_id=%s workflow_id=%s duration_s=%.3f",
                task_id,
                info.workflow_id,
                elapsed,
            )
            return RunResult(done=True)

        activity_ended = threading.Event()
        on_progress, read_progress = _make_progress_tracker(
            prior_progress,
            info,
            asyncio.get_running_loop(),
            contextvars.copy_context(),
            activity_ended,
        )
        cancel_event = threading.Event()
        max_attempts_val: int | None = (
            info.retry_policy.maximum_attempts
            if info.retry_policy is not None
            else spec.config.max_attempts
        )
        is_final = bool(
            max_attempts_val is not None
            and max_attempts_val > 0
            and info.attempt >= max_attempts_val
        )
        task_ctx = TaskContext(
            task_id=task_id,
            workflow_id=info.workflow_id,
            run_id=info.workflow_run_id,
            task_queue=info.task_queue,
            attempt=info.attempt,
            max_attempts=max_attempts_val,
            wave=_parse_wave_from_activity_id(info.activity_id),
            is_final_attempt=is_final,
        )
        resolved_set = set(resolved_dep_ids or ())
        heartbeat_task: asyncio.Task[None] | None = None
        if spec.config.auto_heartbeat:
            hb_interval = _effective_heartbeat_interval(
                self.heartbeat_interval_seconds, info
            )
            heartbeat_task = asyncio.create_task(
                _heartbeat_loop(hb_interval, read_progress)
            )

        try:
            with bind_progress_context(
                on_progress,
                read_progress,
                cancel_event=cancel_event,
                task_context=task_ctx,
            ):
                await self._invoke_hook(task, "before_run", spec)
                run_result = await self._invoke_task_run(
                    task, resolved_set, read_progress
                )

            if run_result.done:
                await self._verify_output(task, spec)
                with bind_progress_context(
                    on_progress,
                    read_progress,
                    cancel_event=cancel_event,
                    task_context=task_ctx,
                ):
                    await self._invoke_hook(task, "after_run", spec)

            elapsed = time.monotonic() - started
            if run_result.done:
                self._record_run_metrics(spec, "succeeded", elapsed)
                _logger.info(
                    "Task succeeded task_id=%s workflow_id=%s attempt=%d duration_s=%.3f",
                    task_id,
                    info.workflow_id,
                    info.attempt,
                    elapsed,
                )
            else:
                self._record_run_metrics(spec, "yielded", elapsed)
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
            elapsed = time.monotonic() - started
            self._record_run_metrics(spec, "cancelled", elapsed)
            _logger.warning(
                "Task cancelled task_id=%s workflow_id=%s attempt=%d duration_s=%.3f",
                task_id,
                info.workflow_id,
                info.attempt,
                elapsed,
            )
            raise
        except Exception as err:
            elapsed = time.monotonic() - started
            self._record_run_metrics(spec, "failed", elapsed)
            is_final_err = _is_final_attempt_for_error(err, info, spec)
            _logger.warning(
                "Task failed task_id=%s workflow_id=%s attempt=%d final=%s error_type=%s duration_s=%.3f",
                task_id,
                info.workflow_id,
                info.attempt,
                is_final_err,
                type(err).__name__,
                elapsed,
            )
            err_ctx = TaskContext(
                task_id=task_ctx.task_id,
                workflow_id=task_ctx.workflow_id,
                run_id=task_ctx.run_id,
                task_queue=task_ctx.task_queue,
                attempt=task_ctx.attempt,
                max_attempts=task_ctx.max_attempts,
                wave=task_ctx.wave,
                is_final_attempt=is_final_err,
            )
            with bind_progress_context(
                on_progress,
                read_progress,
                cancel_event=cancel_event,
                task_context=err_ctx,
            ):
                if is_final_err:
                    await self._invoke_hook(task, "on_failure", spec, err)
                else:
                    await self._invoke_hook(task, "on_retry", spec, err)
            raise
        finally:
            activity_ended.set()
            if heartbeat_task is not None:
                heartbeat_task.cancel()
                with contextlib.suppress(asyncio.CancelledError):
                    await heartbeat_task

    @activity.defn
    async def notify_timeout(
        self,
        spec: TaskSpec,
        error_message: str,
        workflow_id: str,
        run_id: str,
        attempt: int = 1,
        max_attempts: int | None = None,
        wave: int = 0,
    ) -> None:
        """Dispatch ``Task.on_timeout(TimeoutError(...))`` on a healthy worker after a timeout."""
        self._ensure_module_allowed(spec)
        task = await _run_sync(self._executor, spec.instantiate)
        task_ctx = TaskContext(
            task_id=spec.task_id(),
            workflow_id=workflow_id,
            run_id=run_id,
            task_queue=activity.info().task_queue,
            attempt=attempt,
            max_attempts=max_attempts,
            wave=wave,
            is_final_attempt=True,
        )
        with bind_progress_context(
            lambda _m, _p, _c: None,
            lambda: None,
            task_context=task_ctx,
        ):
            await self._invoke_hook(
                task, "on_timeout", spec, TimeoutError(error_message)
            )

    @activity.defn
    async def await_existing_dag_workflow(
        self,
        workflow_id: str,
        task_id: str,
    ) -> ExecutionSummary:
        """Inspect or await an already-started child ``DAGWorkflow`` for backfill deduplication.

        Returns ``ALREADY_DONE`` only when the existing execution already completed
        successfully. If the execution is still running, awaits its completion with
        heartbeating so an overlapping backfill observes the true success/failure outcome.
        """
        hb_interval = _effective_heartbeat_interval(
            self.heartbeat_interval_seconds, activity.info()
        )
        heartbeat_task = asyncio.create_task(_heartbeat_loop(hb_interval))
        try:
            handle = self.client.get_workflow_handle(workflow_id)
            desc = await handle.describe()
            if desc.status == WorkflowExecutionStatus.COMPLETED:
                return ExecutionSummary(
                    root_task_id=task_id,
                    outcomes={
                        task_id: TaskOutcome(
                            task_id=task_id,
                            status=TaskStatus.ALREADY_DONE,
                        )
                    },
                )
            if desc.status == WorkflowExecutionStatus.RUNNING:
                try:
                    raw_res = await handle.result()
                    return coerce_execution_summary(raw_res)
                except WorkflowFailureError as err:
                    cause = err.cause
                    if (
                        isinstance(cause, ApplicationError)
                        and cause.type == "DAGFailed"
                        and cause.details
                    ):
                        with contextlib.suppress(TypeError):
                            return coerce_execution_summary(cause.details[0])
                    return ExecutionSummary(
                        root_task_id=task_id,
                        outcomes={
                            task_id: TaskOutcome(
                                task_id=task_id,
                                status=TaskStatus.FAILED,
                                error=str(cause or err),
                            )
                        },
                    )
            # Existing run ended in FAILED / CANCELED / TERMINATED / TIMED_OUT.
            status_name = desc.status.name if desc.status is not None else "UNKNOWN"
            return ExecutionSummary(
                root_task_id=task_id,
                outcomes={
                    task_id: TaskOutcome(
                        task_id=task_id,
                        status=TaskStatus.FAILED,
                        error=f"Existing workflow {workflow_id} ended with status {status_name}",
                    )
                },
            )
        finally:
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
        """Acquire logical resources from ``ResourceManagerWorkflow`` without blocking updates.

        Uses the non-blocking ``try_acquire`` Update to grant or enqueue in strict
        FIFO order and polls the read-only ``check_lease`` Query until promoted,
        avoiding Temporal's ``maxInFlightUpdates`` ceiling and cross-pool starvation.

        Returns the manager's configured ``lease_ttl_seconds`` (or ``None`` if TTL
        is disabled) so ``DAGWorkflow`` can clamp its lease renewal interval safely.
        """
        hb_interval = _effective_heartbeat_interval(
            self.heartbeat_interval_seconds, activity.info()
        )
        heartbeat_task = asyncio.create_task(_heartbeat_loop(hb_interval))
        try:
            while True:
                handle = self.client.get_workflow_handle(resource_manager_id)
                try:
                    res: Any = await handle.execute_update(
                        "try_acquire", args=[lease_id, req]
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
                    cause = err.cause
                    detail = str(cause) if cause else str(err)
                    is_permanent = isinstance(cause, ApplicationError) and (
                        cause.non_retryable
                        or cause.type
                        in (
                            "ValueError",
                            "CapacityReducedError",
                            "LeaseCancelled",
                            "InvalidResourceRequest",
                        )
                    )
                    if is_permanent:
                        err_type = (
                            cause.type
                            if isinstance(cause, ApplicationError) and cause.type
                            else "InvalidResourceRequest"
                        )
                        raise ApplicationError(
                            detail,
                            type=err_type,
                            non_retryable=True,
                        ) from err
                    raise

                if isinstance(res, Mapping):
                    raw_ttl = res.get("lease_ttl_seconds")
                    ttl = float(raw_ttl) if isinstance(raw_ttl, (int, float)) else None
                    if res.get("acquired") or res.get("status") == "acquired":
                        return ttl
                else:
                    ttl = None

                # Queued in ResourceManagerWorkflow FIFO queue: poll read-only
                # check_lease query (zero history events, zero in-flight updates)
                # with exponential backoff and jitter to avoid query storms on
                # long waits.
                poll_delay = 0.05
                refresh_interval: float | None = (
                    min(600.0, max(20.0, max(60.0, ttl) / 2.0))
                    if ttl and ttl > 0
                    else None
                )
                last_refresh = time.monotonic()
                while True:
                    sleep_for = (
                        poll_delay * random.uniform(0.85, 1.15)
                        if poll_delay >= 0.2
                        else poll_delay
                    )
                    await asyncio.sleep(sleep_for)
                    poll_delay = min(2.0, poll_delay * 1.5)
                    if (
                        refresh_interval is not None
                        and time.monotonic() - last_refresh >= refresh_interval
                    ):
                        break
                    q_handle = self.client.get_workflow_handle(resource_manager_id)
                    try:
                        status_res: Any = await q_handle.query(
                            "check_lease", args=[lease_id]
                        )
                    except RPCError as err:
                        if err.status == RPCStatusCode.NOT_FOUND:
                            raise ApplicationError(
                                f"ResourceManagerWorkflow {resource_manager_id!r} was not found. "
                                "Start it with ensure_resource_manager() or pass --resource.",
                                type="ResourceManagerNotFound",
                                non_retryable=True,
                            ) from err
                        continue
                    except Exception:
                        continue

                    if not isinstance(status_res, Mapping):
                        break
                    st = status_res.get("status")
                    if st == "acquired" or status_res.get("acquired"):
                        q_ttl = status_res.get("lease_ttl_seconds")
                        return float(q_ttl) if isinstance(q_ttl, (int, float)) else ttl
                    if st == "cancelled":
                        raise ApplicationError(
                            f"Resource lease {lease_id!r} was released before acquisition completed.",
                            type="LeaseCancelled",
                            non_retryable=True,
                        )
                    if st == "failed":
                        err_type = str(
                            status_res.get("error_type") or "CapacityReducedError"
                        )
                        err_msg = str(
                            status_res.get("error") or "Resource acquisition failed"
                        )
                        raise ApplicationError(
                            err_msg,
                            type=err_type,
                            non_retryable=True,
                        )
                    if st == "not_found":
                        # Re-enqueue via try_acquire (e.g., waiter expired or rotated out)
                        break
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
