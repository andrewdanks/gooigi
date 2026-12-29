"""Fast, zero-Temporal in-process DAG runner for unit tests and local notebooks.

Mirrors `DAGWorkflow` + `GooigiActivities` semantics (backward pruning,
diamond deduplication, dynamic `yield`, retries, checkpoints, lifecycle hooks,
`verify_complete`, `ExternalTask`, `WrapperTask`, and selective `force`) without
starting a Temporal server or worker process.
"""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Generator
from datetime import UTC, datetime
import inspect
import json
import logging
import threading
from typing import Any

from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.spec import TaskSpec
from gooigi.task import (
    _UNSET,
    ExternalTask,
    Task,
    TaskContext,
    WrapperTask,
    _iter_tasks,
    _maybe_await,
    _targets_complete,
    _targets_complete_async,
    _targets_have_async_check,
    bind_progress_context,
    resolve_task_outputs,
)

_logger = logging.getLogger(__name__)
_GENERATOR_EXHAUSTED = object()


async def _check_complete(task: Task) -> bool:
    if type(task).complete is not Task.complete:
        if inspect.iscoroutinefunction(task.complete):
            return bool(await task.complete())
        res = await asyncio.to_thread(task.complete)
        return bool(await _maybe_await(res))
    output = await asyncio.to_thread(task.output)
    if _targets_have_async_check(output):
        return await _targets_complete_async(output)
    return await asyncio.to_thread(_targets_complete, output)


async def _invoke_hook(task: Task, hook_name: str, *args: Any) -> None:
    hook = getattr(task, hook_name, None)
    if not callable(hook):
        return
    base_hook = getattr(Task, hook_name, None)
    if getattr(type(task), hook_name, None) is base_hook:
        return
    try:
        if inspect.iscoroutinefunction(hook):
            await hook(*args)
        else:
            res = await asyncio.to_thread(hook, *args)
            if inspect.isawaitable(res):
                await res
    except Exception as err:
        _logger.warning(
            "Task hook %s failed for %s: %s: %s",
            hook_name,
            type(task).__name__,
            type(err).__name__,
            err,
        )


def _advance_sync_generator(gen: Generator[Any, Any, Any], send_val: Any) -> Any:
    try:
        return gen.send(send_val)
    except StopIteration:
        return _GENERATOR_EXHAUSTED


def _normalize_task_objs(value: Any) -> list[Task]:
    if value is None:
        return []
    return list(_iter_tasks(value))


class _IncompleteTargetError(RuntimeError):
    """Non-retryable local verification error matching Temporal's IncompleteTargetError."""


class _LocalDAGRunner:
    def __init__(
        self,
        root: Task,
        *,
        force: bool = False,
        force_upstream: bool = False,
        max_attempts: int = 1,
        max_dynamic_waves: int = 100,
    ) -> None:
        self._root = root
        self._root_spec = TaskSpec.from_task(root)
        self._root_id = self._root_spec.task_id()
        self._force = force
        self._force_upstream = force_upstream
        self._max_attempts = max(1, max_attempts)
        self._max_dynamic_waves = max(1, max_dynamic_waves)
        self._in_flight: dict[str, asyncio.Task[bool]] = {}
        self._edges: dict[str, set[str]] = {}
        self._labels: dict[str, str] = {}
        self._started_at: dict[str, str] = {}
        self._finished_at: dict[str, str] = {}
        self._outcomes: dict[str, TaskOutcome] = {}

    def _should_force(self, task: Task, task_id: str) -> bool:
        if isinstance(task, ExternalTask):
            return False
        if self._force_upstream:
            return True
        if self._force:
            return task_id == self._root_id
        return False

    def _would_create_cycle(self, parent_id: str, dep_id: str) -> bool:
        if parent_id == dep_id:
            return True
        visited: set[str] = set()
        stack = [dep_id]
        while stack:
            node = stack.pop()
            if node == parent_id:
                return True
            if node in visited:
                continue
            visited.add(node)
            stack.extend(self._edges.get(node, ()))
        return False

    def _set_outcome(
        self, task_id: str, status: TaskStatus, error: str | None = None
    ) -> None:
        now_iso = datetime.now(UTC).isoformat()
        if status == TaskStatus.RUNNING and task_id not in self._started_at:
            self._started_at[task_id] = now_iso
        elif status in (
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.UPSTREAM_FAILED,
            TaskStatus.ALREADY_DONE,
        ):
            self._finished_at[task_id] = now_iso
        self._outcomes[task_id] = TaskOutcome(
            task_id=task_id,
            status=status,
            error=error,
            label=self._labels.get(task_id),
            started_at=self._started_at.get(task_id),
            finished_at=self._finished_at.get(task_id),
        )

    def _ensure(self, task: Task) -> asyncio.Task[bool]:
        spec = TaskSpec.from_task(task)
        task_id = spec.task_id()
        if task_id in self._in_flight:
            return self._in_flight[task_id]
        self._labels[task_id] = spec.display_name()
        self._set_outcome(task_id, TaskStatus.PENDING)
        self._in_flight[task_id] = asyncio.create_task(
            self._execute_task(task, spec, task_id)
        )
        return self._in_flight[task_id]

    async def _run_single_attempt(
        self,
        task: Task,
        spec: TaskSpec,
        task_id: str,
        *,
        attempt: int,
        max_attempts: int,
        wave: int,
        resolved_set: set[str],
        progress_state: dict[str, Any],
    ) -> tuple[bool, list[Task]]:
        """Execute one attempt of `task.run()`, returning `(done, yielded_tasks)`."""
        cancel_event = threading.Event()
        is_final = max_attempts > 0 and attempt >= max_attempts
        ctx = TaskContext(
            task_id=task_id,
            workflow_id="local",
            run_id="local",
            task_queue=spec.config.task_queue or "default",
            attempt=attempt,
            max_attempts=max_attempts,
            wave=wave,
            is_final_attempt=is_final,
        )

        progress_lock = threading.Lock()

        def _on_progress(
            message: str | None, percentage: float | None, checkpoint: Any
        ) -> None:
            encoded_ckpt = _UNSET
            if checkpoint is not _UNSET:
                # Mirror Temporal heartbeat JSON serialization so non-JSON
                # checkpoints fail fast in local tests and nested dicts cannot
                # mutate across retries.
                encoded_ckpt = json.loads(json.dumps(checkpoint, allow_nan=False))
            with progress_lock:
                if message is not None:
                    progress_state["status_message"] = message
                if percentage is not None:
                    progress_state["progress_percentage"] = percentage
                if encoded_ckpt is not _UNSET:
                    progress_state["checkpoint"] = encoded_ckpt

        def _read_progress() -> dict[str, Any] | None:
            with progress_lock:
                if not progress_state:
                    return None
                return dict(json.loads(json.dumps(progress_state, allow_nan=False)))

        non_retryable = set(spec.config.non_retryable_error_types)

        try:
            with bind_progress_context(
                _on_progress,
                _read_progress,
                cancel_event=cancel_event,
                task_context=ctx,
            ):
                await _invoke_hook(task, "before_run")
                done, yielded_tasks = await self._drive_run(task, resolved_set)

            if done:
                declared_output = await asyncio.to_thread(task.output)
                has_custom_complete = type(task).complete is not Task.complete
                should_verify = (
                    spec.config.verify_complete
                    and not isinstance(task, WrapperTask)
                    and (declared_output is not None or has_custom_complete)
                )
                if should_verify and not await _check_complete(task):
                    detail = (
                        "its output target is not complete."
                        if declared_output is not None
                        else "complete() still returned False."
                    )
                    raise _IncompleteTargetError(
                        f"IncompleteTargetError: Task {spec.display_name()} finished run() but {detail}"
                    )
                with bind_progress_context(
                    _on_progress,
                    _read_progress,
                    cancel_event=cancel_event,
                    task_context=ctx,
                ):
                    await _invoke_hook(task, "after_run")

            return done, yielded_tasks
        except asyncio.CancelledError:
            cancel_event.set()
            raise
        except Exception as err:
            is_non_retryable = (
                isinstance(err, _IncompleteTargetError)
                or type(err).__name__ in non_retryable
            )
            will_fail_finally = is_non_retryable or (
                max_attempts > 0 and attempt >= max_attempts
            )
            err_ctx = TaskContext(
                task_id=ctx.task_id,
                workflow_id=ctx.workflow_id,
                run_id=ctx.run_id,
                task_queue=ctx.task_queue,
                attempt=ctx.attempt,
                max_attempts=ctx.max_attempts,
                wave=ctx.wave,
                is_final_attempt=will_fail_finally,
            )
            with bind_progress_context(
                _on_progress,
                _read_progress,
                cancel_event=cancel_event,
                task_context=err_ctx,
            ):
                if will_fail_finally:
                    await _invoke_hook(task, "on_failure", err)
                else:
                    await _invoke_hook(task, "on_retry", err)
            raise

    async def _drive_run(
        self, task: Task, resolved_set: set[str]
    ) -> tuple[bool, list[Task]]:
        if inspect.isasyncgenfunction(task.run):
            return await self._drive_async_gen(task.run(), resolved_set)
        if inspect.iscoroutinefunction(task.run):
            result: Any = await task.run()
        else:
            result = await asyncio.to_thread(task.run)
            if inspect.isawaitable(result):
                await result
                return True, []
        if inspect.isasyncgen(result):
            return await self._drive_async_gen(result, resolved_set)
        if inspect.isgenerator(result):
            return await self._drive_sync_gen(result, resolved_set)
        return True, []

    async def _drive_sync_gen(
        self, gen: Generator[Any, Any, Any], resolved_set: set[str]
    ) -> tuple[bool, list[Task]]:
        try:
            send_val: Any = None
            while True:
                yielded = await asyncio.to_thread(
                    _advance_sync_generator, gen, send_val
                )
                if yielded is _GENERATOR_EXHAUSTED:
                    return True, []
                dep_tasks = _normalize_task_objs(yielded)
                if not dep_tasks or all(
                    TaskSpec.from_task(d).task_id() in resolved_set for d in dep_tasks
                ):
                    send_val = resolve_task_outputs(yielded)
                    continue
                return False, dep_tasks
        finally:
            await asyncio.to_thread(gen.close)

    async def _drive_async_gen(
        self, agen: AsyncGenerator[Any, Any], resolved_set: set[str]
    ) -> tuple[bool, list[Task]]:
        try:
            send_val: Any = None
            while True:
                try:
                    yielded = await agen.asend(send_val)
                except StopAsyncIteration:
                    return True, []
                dep_tasks = _normalize_task_objs(yielded)
                if not dep_tasks or all(
                    TaskSpec.from_task(d).task_id() in resolved_set for d in dep_tasks
                ):
                    send_val = resolve_task_outputs(yielded)
                    continue
                return False, dep_tasks
        finally:
            await agen.aclose()

    async def _execute_task(self, task: Task, spec: TaskSpec, task_id: str) -> bool:
        should_force = self._should_force(task, task_id)

        # 1. Backward pruning
        if not should_force:
            try:
                is_complete = await _check_complete(task)
            except Exception as err:
                self._set_outcome(
                    task_id, TaskStatus.FAILED, f"{type(err).__name__}: {err}"
                )
                return False
            if is_complete:
                self._set_outcome(task_id, TaskStatus.ALREADY_DONE)
                return True

        # 2. Discover static dependencies
        try:
            if inspect.iscoroutinefunction(task.requires):
                raw_deps: Any = await task.requires()
            else:
                raw_deps = await asyncio.to_thread(task.requires)
                if inspect.isawaitable(raw_deps):
                    raw_deps = await raw_deps
            deps = _normalize_task_objs(raw_deps)
            dep_ids = [TaskSpec.from_task(dep).task_id() for dep in deps]
        except Exception as err:
            self._set_outcome(
                task_id, TaskStatus.FAILED, f"{type(err).__name__}: {err}"
            )
            return False

        # Two-pass cycle check so a failing sibling never leaves dangling edges.
        for dep_id in dep_ids:
            if self._would_create_cycle(task_id, dep_id):
                self._set_outcome(
                    task_id, TaskStatus.FAILED, f"Cycle detected: {task_id} -> {dep_id}"
                )
                return False
        for dep_id in dep_ids:
            self._edges.setdefault(task_id, set()).add(dep_id)

        if deps:
            dep_results = await asyncio.gather(*(self._ensure(d) for d in deps))
            if not all(dep_results):
                self._set_outcome(task_id, TaskStatus.UPSTREAM_FAILED)
                return False

        # 3. Execute run() across dynamic yield waves with retry support
        configured_max = (
            spec.config.max_attempts
            if spec.config.max_attempts is not None
            else self._max_attempts
        )
        if configured_max <= 0:
            _logger.warning(
                "Task %s has max_attempts=%d (unlimited in Temporal); capping to %d in run_local().",
                task_id,
                configured_max,
                self._max_attempts,
            )
            task_max_attempts = self._max_attempts
        else:
            task_max_attempts = configured_max
        non_retryable = set(spec.config.non_retryable_error_types)
        resolved_set: set[str] = set()
        progress_state: dict[str, Any] = {}
        wave = 0

        while True:
            self._set_outcome(task_id, TaskStatus.RUNNING)

            done = False
            yielded_tasks: list[Task] = []
            last_err: Exception | None = None
            attempt = 0
            while True:
                attempt += 1
                try:
                    if (not should_force or isinstance(task, ExternalTask)) and (
                        await _check_complete(task)
                    ):
                        done = True
                        last_err = None
                        break
                    done, yielded_tasks = await self._run_single_attempt(
                        task,
                        spec,
                        task_id,
                        attempt=attempt,
                        max_attempts=task_max_attempts,
                        wave=wave,
                        resolved_set=resolved_set,
                        progress_state=progress_state,
                    )
                    last_err = None
                    break
                except Exception as err:
                    last_err = err
                    is_non_retryable = (
                        isinstance(err, _IncompleteTargetError)
                        or type(err).__name__ in non_retryable
                    )
                    if is_non_retryable or attempt >= task_max_attempts:
                        break

            if last_err is not None:
                err_msg = (
                    str(last_err)
                    if isinstance(last_err, _IncompleteTargetError)
                    else f"{type(last_err).__name__}: {last_err}"
                )
                self._set_outcome(task_id, TaskStatus.FAILED, err_msg)
                return False

            if done:
                break

            wave += 1
            if wave > self._max_dynamic_waves:
                self._set_outcome(
                    task_id,
                    TaskStatus.FAILED,
                    f"Task {task_id} exceeded max_dynamic_waves ({self._max_dynamic_waves})",
                )
                return False

            try:
                yielded_ids = [
                    TaskSpec.from_task(dep).task_id() for dep in yielded_tasks
                ]
            except Exception as err:
                self._set_outcome(
                    task_id, TaskStatus.FAILED, f"{type(err).__name__}: {err}"
                )
                return False

            for dep_id in yielded_ids:
                if self._would_create_cycle(task_id, dep_id):
                    self._set_outcome(
                        task_id,
                        TaskStatus.FAILED,
                        f"Cycle detected while adding dynamic dependency: {task_id} -> {dep_id}",
                    )
                    return False
            for dep_id in yielded_ids:
                self._edges.setdefault(task_id, set()).add(dep_id)

            self._set_outcome(task_id, TaskStatus.PENDING_DYNAMIC)
            dep_results = await asyncio.gather(
                *(self._ensure(d) for d in yielded_tasks)
            )
            if not all(dep_results):
                self._set_outcome(
                    task_id,
                    TaskStatus.UPSTREAM_FAILED,
                    f"Dynamic dependency failed for {task_id}",
                )
                return False

            for dep_id in yielded_ids:
                resolved_set.add(dep_id)

        self._set_outcome(task_id, TaskStatus.SUCCEEDED)
        return True

    async def run(self) -> ExecutionSummary:
        started_at = datetime.now(UTC).isoformat()
        await self._ensure(self._root)
        finished_at = datetime.now(UTC).isoformat()
        return ExecutionSummary(
            root_task_id=self._root_id,
            outcomes=dict(self._outcomes),
            started_at=started_at,
            finished_at=finished_at,
        )


async def arun_local(
    task: Task,
    *,
    force: bool = False,
    force_upstream: bool = False,
    max_attempts: int = 1,
    max_dynamic_waves: int = 100,
    fail_on_error: bool = False,
) -> ExecutionSummary:
    """Execute a `Task` DAG in-process (async) without starting Temporal.

    Ideal for fast unit tests and notebooks where Temporal server startup
    latency is unnecessary. Supports backward pruning, diamond deduplication,
    dynamic `yield`, retries, checkpoints, lifecycle hooks (`before_run`,
    `after_run`, `on_retry`, `on_failure`), `TaskContext`, `verify_complete`,
    `ExternalTask`, `WrapperTask`, and selective `force` / `force_upstream`.

    Args:
        task: Root `Task` instance to execute.
        force: If `True`, bypass `complete()` pruning on the root task.
        force_upstream: If `True`, bypass `complete()` pruning on the root task
            and all non-`ExternalTask` upstream tasks.
        max_attempts: Default max attempts for `run()` when `TaskConfig.max_attempts`
            is `None`.
        max_dynamic_waves: Upper bound on dynamic `yield` waves per task.
        fail_on_error: If `True`, raise `RuntimeError` with the formatted
            execution summary when any task fails.

    Returns:
        An `ExecutionSummary` identical in shape to `run_task()`.
    """
    runner = _LocalDAGRunner(
        task,
        force=force,
        force_upstream=force_upstream,
        max_attempts=max_attempts,
        max_dynamic_waves=max_dynamic_waves,
    )
    summary = await runner.run()
    if fail_on_error and summary.has_failures():
        raise RuntimeError(summary.format())
    return summary


def run_local(
    task: Task,
    *,
    force: bool = False,
    force_upstream: bool = False,
    max_attempts: int = 1,
    max_dynamic_waves: int = 100,
    fail_on_error: bool = False,
) -> ExecutionSummary:
    """Execute a `Task` DAG synchronously in-process without starting Temporal.

    Wrapper around `arun_local()` for standard synchronous `pytest` unit
    tests. Inside an existing asyncio event loop, `await arun_local(...)`
    instead.
    """
    try:
        asyncio.get_running_loop()
    except RuntimeError:
        pass
    else:
        raise RuntimeError(
            "run_local() cannot be called from a running event loop; "
            "use `await arun_local(...)` instead."
        )
    return asyncio.run(
        arun_local(
            task,
            force=force,
            force_upstream=force_upstream,
            max_attempts=max_attempts,
            max_dynamic_waves=max_dynamic_waves,
            fail_on_error=fail_on_error,
        )
    )


__all__ = [
    "arun_local",
    "run_local",
]
