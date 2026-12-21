"""Core Gooigi DAG interpreter implemented as a Temporal Workflow."""

from __future__ import annotations

import asyncio
import contextlib
from dataclasses import dataclass
from datetime import timedelta
import hashlib
import json
from typing import Any

from temporalio import workflow
from temporalio.common import RetryPolicy, SearchAttributeKey
from temporalio.exceptions import ActivityError, ApplicationError, CancelledError

from gooigi._formatting import (
    format_dag_current_details,
    format_failure_traceback,
    truncate_text,
)
from gooigi.models import (
    DAGEdge,
    DAGSnapshot,
    ExecutionSummary,
    RunResult,
    TaskNodeSnapshot,
    TaskOutcome,
    TaskStatus,
)
from gooigi.spec import TaskSpec

_truncate_text = truncate_text

_MAX_CURRENT_DETAILS_TASKS = 100
_MAX_CURRENT_DETAILS_EDGES = 100
_MAX_ERROR_CHARS = 4096
_MAX_TRACEBACK_CHARS = 16384
_MAX_DAG_FAILED_MESSAGE_CHARS = 32768
_SCHEDULED_START_TIME_KEY = SearchAttributeKey.for_datetime(
    "TemporalScheduledStartTime"
)


@dataclass
class DAGRunInput:
    """Input configuration for `DAGWorkflow`.

    Attributes:
        root: Serialized root `TaskSpec` for the DAG run.
        resource_manager_id: Workflow ID of the `ResourceManagerWorkflow` to
            acquire logical resources from, or `None` if unused.
        fail_workflow_on_task_error: If `True` (default), fail the workflow
            with `ApplicationError(type="DAGFailed")` when any task fails.
        max_attempts: Default maximum attempts for `run()` activities when a
            task's `TaskConfig.max_attempts` is `None`.
        check_max_attempts: Maximum attempts for read-only `is_complete()` and
            `requires()` check activities.
        activity_timeout_seconds: Default start-to-close timeout (seconds) for
            `run()` activities when `TaskConfig.timeout_seconds` is `None`.
        heartbeat_timeout_seconds: Default heartbeat timeout (seconds) when
            `TaskConfig.heartbeat_timeout_seconds` is `None`.
        max_dynamic_waves: Upper bound on dynamic `yield` waves per task before
            failing to guard against non-deterministic yield loops.
        lease_renew_interval_seconds: Interval (seconds) between resource lease
            renewal activities, or `None` to disable renewal.
        resource_acquire_timeout_seconds: Maximum time (seconds) a task may
            wait to acquire logical resources.
        logical_date_param: Optional root parameter name to inject Temporal's
            `TemporalScheduledStartTime` into on scheduled fires.
        logical_date_format: `"date"` (`YYYY-MM-DD`) or `"datetime"` (ISO-8601)
            formatting for `logical_date_param`.
        resolve_root_spec: If `True`, hydrate `root` on a worker via
            `resolve_spec` before running (used for remote UI triggers).
        root_config_override: Optional partial `TaskConfig` JSON dict applied
            during `resolve_root_spec`.
    """

    root: TaskSpec
    resource_manager_id: str | None = None
    fail_workflow_on_task_error: bool = True
    max_attempts: int = 1
    check_max_attempts: int = 3
    activity_timeout_seconds: int = 3600
    heartbeat_timeout_seconds: int = 30
    max_dynamic_waves: int = 100
    lease_renew_interval_seconds: float | None = 1200.0
    resource_acquire_timeout_seconds: int = 86400
    logical_date_param: str | None = None
    logical_date_format: str = "date"
    resolve_root_spec: bool = False
    root_config_override: dict[str, Any] | None = None


def _inject_logical_date(spec: TaskSpec, param_name: str, fmt: str) -> TaskSpec:
    """Inject Temporal's scheduled logical timestamp into `spec.params`."""
    scheduled = workflow.info().typed_search_attributes.get(_SCHEDULED_START_TIME_KEY)
    dt = scheduled if scheduled is not None else workflow.now()
    value = dt.isoformat() if fmt == "datetime" else dt.date().isoformat()
    params = dict(spec.params)
    params[param_name] = value
    return TaskSpec(
        module=spec.module,
        class_name=spec.class_name,
        params=params,
        config=spec.config,
        insignificant_params=list(spec.insignificant_params),
    )


def _format_activity_error(err: ActivityError) -> str:
    cause = err.cause
    if isinstance(cause, ApplicationError):
        if cause.type:
            return f"{cause.type}: {cause.message}"
        return cause.message
    return str(cause or err)


@workflow.defn
class DAGWorkflow:
    """Durable DAG interpreter mirroring Luigi's backward traversal semantics.

    Key properties:

    * **Backward traversal with pruning**: skips upstream work if `complete()`
      is `True`.
    * **Cascading target versioning**: when a task sets `version`, computes a
      deterministic Merkle hash over `(task_id, version, upstream_versions)`
      (propagating through unversioned intermediates) so bumping an upstream
      task's version automatically invalidates downstream outputs while leaving
      untouched branches `ALREADY_DONE`.
    * **Diamond deduplication**: shared upstream tasks run at most once per DAG
      run.
    * **Dynamic dependencies**: tasks may `yield` new dependencies mid-`run()`;
      the activity returns `RunResult(done=False, yielded_deps=...)` so both
      the worker activity slot and any held logical resources are released
      (marking the parent `PENDING_DYNAMIC`) while yielded dependencies run
      with cycle validation, then resumes the parent on completion.
    * **Fault isolation**: independent branches continue even when a sibling
      fails.
    * **Live observability**: `get_summary` / `get_dag_snapshot` Queries plus
      bounded Temporal UI Current Details.
    """

    @workflow.init
    def __init__(self, config: DAGRunInput) -> None:
        self._config = config
        self._effective_root: TaskSpec = (
            _inject_logical_date(
                config.root, config.logical_date_param, config.logical_date_format
            )
            if config.logical_date_param
            else config.root
        )
        self._root_task_id: str = self._effective_root.task_id()
        self._in_flight: dict[str, asyncio.Task[bool]] = {}
        self._edges: dict[str, set[str]] = {}
        self._dynamic_edges: set[tuple[str, str]] = set()
        self._dynamic_tasks: set[str] = set()
        self._specs: dict[str, TaskSpec] = {}
        self._labels: dict[str, str] = {}
        self._outcomes: dict[str, TaskOutcome] = {}
        self._error_tracebacks: dict[str, str] = {}
        self._started_at: dict[str, str] = {}
        self._finished_at: dict[str, str] = {}
        self._requires_cache: dict[str, list[TaskSpec]] = {}
        self._requires_in_flight: dict[str, asyncio.Task[list[TaskSpec]]] = {}
        self._version_in_flight: dict[str, asyncio.Task[str | None]] = {}
        self._effective_versions: dict[str, str | None] = {}
        self._executed_versions: dict[str, str | None] = {}
        self._resource_manager_id: str | None = config.resource_manager_id
        self._max_attempts: int = config.max_attempts
        self._check_max_attempts: int = max(1, config.check_max_attempts)
        self._activity_timeout_seconds: int = config.activity_timeout_seconds
        self._heartbeat_timeout_seconds: int = config.heartbeat_timeout_seconds
        self._max_dynamic_waves: int = config.max_dynamic_waves
        self._lease_renew_interval_seconds: float | None = (
            config.lease_renew_interval_seconds
        )
        self._resource_acquire_timeout_seconds: int = (
            config.resource_acquire_timeout_seconds
        )

    def _raise_if_dag_failed(
        self,
        config: DAGRunInput,
        summary: ExecutionSummary,
        *,
        cause: Exception | None = None,
    ) -> None:
        if config.fail_workflow_on_task_error and summary.has_failures():
            msg = (
                truncate_text(summary.format_ascii(), _MAX_DAG_FAILED_MESSAGE_CHARS)
                or "DAG failed"
            )
            err = ApplicationError(
                msg,
                summary,
                type="DAGFailed",
                non_retryable=True,
            )
            if cause is not None:
                raise err from cause
            raise err

    def _fail_from_activity_error(
        self, task_id: str, context: str, err: ActivityError
    ) -> bool:
        if isinstance(err.cause, CancelledError):
            raise err
        error_msg = _format_activity_error(err)
        workflow.logger.warning("%s for %s: %s", context, task_id, error_msg)
        self._set_outcome(
            task_id,
            TaskStatus.FAILED,
            error_msg,
            format_failure_traceback(err.failure),
        )
        return False

    @workflow.run
    async def run(self, config: DAGRunInput) -> ExecutionSummary:
        """Execute the DAG rooted at `config.root` and return its `ExecutionSummary`."""
        if config.resolve_root_spec:
            try:
                resolved: TaskSpec = await workflow.execute_activity(
                    "resolve_spec",
                    args=[self._effective_root, config.root_config_override],
                    start_to_close_timeout=timedelta(seconds=60),
                    retry_policy=RetryPolicy(maximum_attempts=self._check_max_attempts),
                    result_type=TaskSpec,
                    summary=f"resolve {self._effective_root.display_name()}",
                )
                self._effective_root = (
                    _inject_logical_date(
                        resolved, config.logical_date_param, config.logical_date_format
                    )
                    if config.logical_date_param
                    else resolved
                )
                self._root_task_id = self._effective_root.task_id()
            except ActivityError as err:
                root_id = self._effective_root.task_id()
                self._specs[root_id] = self._effective_root
                self._labels[root_id] = self._effective_root.display_name()
                self._fail_from_activity_error(root_id, "resolve_spec() failed", err)
                summary = self.get_summary()
                self._raise_if_dag_failed(config, summary, cause=err)
                return summary

        await self._ensure(self._effective_root)
        summary = self.get_summary()
        self._raise_if_dag_failed(config, summary)
        return summary

    def _set_outcome(
        self,
        task_id: str,
        status: TaskStatus,
        error: str | None = None,
        traceback: str | None = None,
    ) -> None:
        now_iso = workflow.now().isoformat()
        if status == TaskStatus.RUNNING and task_id not in self._started_at:
            self._started_at[task_id] = now_iso
        elif status in (
            TaskStatus.SUCCEEDED,
            TaskStatus.FAILED,
            TaskStatus.UPSTREAM_FAILED,
            TaskStatus.ALREADY_DONE,
        ):
            self._finished_at[task_id] = now_iso
        clean_err = truncate_text(error, _MAX_ERROR_CHARS)
        clean_tb = truncate_text(traceback, _MAX_TRACEBACK_CHARS)
        if clean_tb:
            self._error_tracebacks[task_id] = clean_tb
        self._outcomes[task_id] = TaskOutcome(
            task_id=task_id, status=status, error=clean_err
        )
        self._update_current_details()

    def _update_current_details(self) -> None:
        """Publish bounded live Markdown task status + DAG edges to Temporal Web UI."""
        workflow.set_current_details(
            format_dag_current_details(
                self.get_summary(),
                self._outcomes,
                self._labels,
                self._edges,
                max_tasks=_MAX_CURRENT_DETAILS_TASKS,
                max_edges=_MAX_CURRENT_DETAILS_EDGES,
            )
        )

    def _would_create_cycle(self, parent_id: str, dep_id: str) -> bool:
        """Return `True` if adding edge `parent_id -> dep_id` forms a cycle."""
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

    def _task_queue_for(self, spec: TaskSpec) -> str:
        if spec.config.task_queue is None:
            return workflow.info().task_queue
        return spec.config.task_queue

    async def _fetch_requires(self, spec: TaskSpec) -> list[TaskSpec]:
        """Fetch, deduplicate, and cache `requires()` for `spec`."""
        task_id = spec.task_id()
        if task_id in self._requires_cache:
            return self._requires_cache[task_id]

        in_flight = self._requires_in_flight.get(task_id)
        if in_flight is None:
            in_flight = asyncio.create_task(
                workflow.execute_activity(
                    "requires",
                    spec,
                    task_queue=self._task_queue_for(spec),
                    start_to_close_timeout=timedelta(seconds=60),
                    retry_policy=RetryPolicy(maximum_attempts=self._check_max_attempts),
                    result_type=list[TaskSpec],
                    summary=f"requires {spec.display_name()}",
                )
            )
            self._requires_in_flight[task_id] = in_flight
        try:
            deps: list[TaskSpec] = await in_flight
        except BaseException:
            if self._requires_in_flight.get(task_id) is in_flight:
                self._requires_in_flight.pop(task_id, None)
            raise
        self._requires_cache[task_id] = deps
        self._requires_in_flight.pop(task_id, None)
        return deps

    async def _resolve_effective_version(
        self,
        spec: TaskSpec,
        visiting: set[str] | None = None,
        *,
        traverse_unversioned: bool = False,
    ) -> str | None:
        """Compute deterministic Merkle version hash across static upstream deps."""
        task_id = spec.task_id()
        if task_id in self._effective_versions:
            cached = self._effective_versions[task_id]
            if cached is not None or not traverse_unversioned:
                return cached

        if spec.config.version is None and not traverse_unversioned:
            self._effective_versions[task_id] = None
            return None

        active = set(visiting or ())
        if task_id in active:
            raise ValueError(f"Cycle detected while resolving version for {task_id}")
        active.add(task_id)

        in_flight = self._version_in_flight.get(task_id)
        if in_flight is not None:
            return await in_flight

        async def _compute() -> str | None:
            deps = await self._fetch_requires(spec)
            dep_versions: list[tuple[str, str | None]] = []
            if deps:
                resolved = await asyncio.gather(
                    *(
                        self._resolve_effective_version(
                            d, active, traverse_unversioned=True
                        )
                        for d in deps
                    )
                )
                dep_versions = [
                    (d.task_id(), v) for d, v in zip(deps, resolved, strict=True)
                ]

            if spec.config.version is None and all(v is None for _, v in dep_versions):
                self._effective_versions[task_id] = None
                return None

            payload = {
                "task_id": task_id,
                "version": spec.config.version,
                "deps": sorted(dep_versions),
            }
            digest = hashlib.sha256(
                json.dumps(payload, sort_keys=True, separators=(",", ":")).encode(
                    "utf-8"
                )
            ).hexdigest()[:16]
            self._effective_versions[task_id] = digest
            return digest

        task = asyncio.create_task(_compute())
        self._version_in_flight[task_id] = task
        try:
            return await task
        finally:
            if self._version_in_flight.get(task_id) is task:
                self._version_in_flight.pop(task_id, None)

    def _ensure(self, spec: TaskSpec) -> asyncio.Task[bool]:
        """Schedule `spec` once and return its shared `asyncio.Task` handle."""
        task_id = spec.task_id()
        desired_version = self._effective_versions.get(task_id)
        if task_id in self._in_flight:
            if (
                desired_version is not None
                and self._executed_versions.get(task_id) is None
            ):
                prev_task = self._in_flight[task_id]
                self._executed_versions[task_id] = desired_version

                async def _rerun_versioned() -> bool:
                    await prev_task
                    return await self._execute_task(spec)

                self._in_flight[task_id] = asyncio.create_task(_rerun_versioned())
            return self._in_flight[task_id]

        self._specs[task_id] = spec
        self._labels[task_id] = spec.display_name()
        self._executed_versions[task_id] = desired_version
        self._set_outcome(task_id, TaskStatus.PENDING)
        self._in_flight[task_id] = asyncio.create_task(self._execute_task(spec))
        return self._in_flight[task_id]

    async def _release_lease_shielded(self, lease_id: str) -> None:
        if not self._resource_manager_id:
            return
        rm_handle = workflow.get_external_workflow_handle(self._resource_manager_id)
        with contextlib.suppress(Exception):
            await asyncio.shield(rm_handle.signal("release", lease_id))

    async def _renew_lease_loop(
        self,
        lease_id: str,
        interval_seconds: float,
        task_id: str,
        label: str,
    ) -> None:
        """Periodically renew `lease_id` and raise if the lease is lost."""
        if not self._resource_manager_id or interval_seconds <= 0:
            return
        while True:
            await asyncio.sleep(interval_seconds)
            renewed: bool = await workflow.execute_activity(
                "renew_resource_lease",
                args=[self._resource_manager_id, lease_id],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(
                    maximum_attempts=10,
                    initial_interval=timedelta(seconds=1),
                    backoff_coefficient=1.5,
                    maximum_interval=timedelta(seconds=15),
                ),
                result_type=bool,
                summary=f"renew lease {label}",
            )
            if not renewed:
                raise ApplicationError(
                    f"Resource lease {lease_id!r} expired or was revoked while "
                    f"{task_id} was running.",
                    type="ResourceLeaseLost",
                    non_retryable=True,
                )

    def _build_run_execution_policy(
        self, spec: TaskSpec
    ) -> tuple[RetryPolicy, int, int]:
        """Compute `(retry_policy, timeout_seconds, heartbeat_timeout_seconds)` for `spec`."""
        cfg = spec.config
        task_max_attempts = (
            cfg.max_attempts if cfg.max_attempts is not None else self._max_attempts
        )
        task_timeout_seconds = (
            cfg.timeout_seconds
            if cfg.timeout_seconds is not None
            else self._activity_timeout_seconds
        )
        task_heartbeat_timeout_seconds = (
            cfg.heartbeat_timeout_seconds
            if cfg.heartbeat_timeout_seconds is not None
            else self._heartbeat_timeout_seconds
        )
        retry_policy = RetryPolicy(
            maximum_attempts=task_max_attempts,
            initial_interval=timedelta(seconds=cfg.retry_initial_interval_seconds),
            backoff_coefficient=cfg.retry_backoff_coefficient,
            non_retryable_error_types=cfg.non_retryable_error_types or None,
        )
        return retry_policy, task_timeout_seconds, task_heartbeat_timeout_seconds

    async def _resolve_version_or_fail(self, spec: TaskSpec) -> tuple[bool, str | None]:
        """Resolve cascading Merkle version for `spec`, returning `(ok, effective_version)`."""
        task_id = spec.task_id()
        effective_version: str | None = self._effective_versions.get(task_id)
        if effective_version is None and spec.config.version is not None:
            try:
                effective_version = await self._resolve_effective_version(spec)
            except ActivityError as err:
                return (
                    self._fail_from_activity_error(
                        task_id, "requires() failed while resolving version", err
                    ),
                    None,
                )
            except ValueError as err:
                workflow.logger.warning("%s", err)
                self._set_outcome(task_id, TaskStatus.FAILED, str(err))
                return False, None
        self._executed_versions[task_id] = effective_version
        return True, effective_version

    async def _check_complete_or_fail(
        self, spec: TaskSpec, effective_version: str | None, run_queue: str
    ) -> tuple[bool, bool]:
        """Run `is_complete` activity, returning `(ok, is_already_complete)`."""
        task_id = spec.task_id()
        try:
            is_complete: bool = await workflow.execute_activity(
                "is_complete",
                args=[spec, effective_version],
                task_queue=run_queue,
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=RetryPolicy(maximum_attempts=self._check_max_attempts),
                result_type=bool,
                summary=f"complete? {spec.display_name()}",
            )
            return True, is_complete
        except ActivityError as err:
            return (
                self._fail_from_activity_error(task_id, "complete() check failed", err),
                False,
            )

    async def _discover_and_run_static_deps(self, spec: TaskSpec) -> bool:
        """Discover static `requires()`, validate acyclicity, and await all upstream tasks."""
        task_id = spec.task_id()
        try:
            deps = await self._fetch_requires(spec)
        except ActivityError as err:
            return self._fail_from_activity_error(task_id, "requires() failed", err)

        for dep in deps:
            dep_id = dep.task_id()
            if self._would_create_cycle(task_id, dep_id):
                msg = f"Cycle detected: {task_id} -> {dep_id}"
                workflow.logger.warning(msg)
                self._set_outcome(task_id, TaskStatus.FAILED, msg)
                return False
            self._edges.setdefault(task_id, set()).add(dep_id)

        if deps:
            dep_results = await asyncio.gather(*(self._ensure(d) for d in deps))
            if not all(dep_results):
                self._set_outcome(task_id, TaskStatus.UPSTREAM_FAILED)
                return False
        return True

    async def _run_activity_wave(
        self,
        spec: TaskSpec,
        *,
        effective_version: str | None,
        run_queue: str,
        run_retry_policy: RetryPolicy,
        task_timeout_seconds: int,
        task_heartbeat_timeout_seconds: int,
        resolved_dep_ids: list[str],
        prior_progress: dict[str, Any] | None,
        wave: int,
    ) -> RunResult | None:
        """Acquire resources (if declared), run one `run()` activity wave, and release lease."""
        task_id = spec.task_id()
        label = spec.display_name()
        cfg = spec.config
        self._set_outcome(task_id, TaskStatus.RUNNING)
        wave_suffix = "" if wave == 0 else f"#w{wave}"
        wf_info = workflow.info()
        lease_id = f"{wf_info.workflow_id}:{wf_info.run_id}:{task_id}#w{wave}"
        acquire_attempted = False
        renew_task: asyncio.Task[None] | None = None

        try:
            if cfg.resources and self._resource_manager_id:
                acquire_attempted = True
                granted_ttl: float | None = await workflow.execute_activity(
                    "acquire_resources",
                    args=[self._resource_manager_id, lease_id, cfg.resources],
                    activity_id=f"acquire:{task_id}{wave_suffix}",
                    schedule_to_close_timeout=timedelta(
                        seconds=self._resource_acquire_timeout_seconds
                    ),
                    start_to_close_timeout=timedelta(
                        seconds=self._resource_acquire_timeout_seconds
                    ),
                    heartbeat_timeout=timedelta(
                        seconds=self._heartbeat_timeout_seconds
                    ),
                    retry_policy=RetryPolicy(
                        initial_interval=timedelta(seconds=1),
                        maximum_interval=timedelta(seconds=30),
                    ),
                    summary=f"acquire {cfg.resources} for {label}",
                )
                effective_renew = self._lease_renew_interval_seconds
                if (
                    effective_renew is not None
                    and effective_renew > 0
                    and isinstance(granted_ttl, (int, float))
                    and granted_ttl > 0
                    and effective_renew >= granted_ttl * 0.8
                ):
                    effective_renew = max(0.1, float(granted_ttl) / 3.0)
                if effective_renew is not None and effective_renew > 0:
                    renew_task = asyncio.create_task(
                        self._renew_lease_loop(
                            lease_id, effective_renew, task_id, label
                        )
                    )

            run_handle = workflow.start_activity(
                "run",
                args=[spec, effective_version, resolved_dep_ids, prior_progress],
                activity_id=f"run:{task_id}{wave_suffix}",
                task_queue=run_queue,
                start_to_close_timeout=timedelta(seconds=task_timeout_seconds),
                heartbeat_timeout=timedelta(seconds=task_heartbeat_timeout_seconds),
                retry_policy=run_retry_policy,
                result_type=RunResult,
                summary=(
                    f"run {label}" if wave == 0 else f"run {label} (wave {wave + 1})"
                ),
            )

            if renew_task is not None:
                done, _ = await workflow.wait(
                    {run_handle, renew_task},
                    return_when=asyncio.FIRST_COMPLETED,
                )
                if renew_task in done and not run_handle.done():
                    run_handle.cancel()
                    with contextlib.suppress(ActivityError, asyncio.CancelledError):
                        await run_handle
                    await renew_task
            run_result: RunResult = await run_handle
            return run_result
        except ActivityError as err:
            self._fail_from_activity_error(task_id, "Task failed", err)
            return None
        except ApplicationError as err:
            error_msg = f"{err.type}: {err.message}" if err.type else err.message
            workflow.logger.warning("Task %s failed: %s", task_id, error_msg)
            self._set_outcome(task_id, TaskStatus.FAILED, error_msg)
            return None
        finally:
            if renew_task is not None:
                renew_task.cancel()
                with contextlib.suppress(
                    asyncio.CancelledError, ActivityError, ApplicationError
                ):
                    await renew_task
            if acquire_attempted and self._resource_manager_id:
                await self._release_lease_shielded(lease_id)

    async def _register_and_run_dynamic_deps(
        self, task_id: str, yielded_deps: list[TaskSpec], next_wave: int
    ) -> bool:
        """Validate, record, and execute a wave of dynamically yielded dependencies."""
        for dep in yielded_deps:
            dep_id = dep.task_id()
            if self._would_create_cycle(task_id, dep_id):
                msg = (
                    "Cycle detected while adding dynamic dependency: "
                    f"{task_id} -> {dep_id}"
                )
                workflow.logger.warning(msg)
                self._set_outcome(task_id, TaskStatus.FAILED, msg)
                return False

        for dep in yielded_deps:
            dep_id = dep.task_id()
            if dep_id not in self._in_flight:
                self._dynamic_tasks.add(dep_id)
            self._specs.setdefault(dep_id, dep)
            self._labels.setdefault(dep_id, dep.display_name())
            self._edges.setdefault(task_id, set()).add(dep_id)
            self._dynamic_edges.add((task_id, dep_id))

        if next_wave > self._max_dynamic_waves:
            msg = (
                f"Task {task_id} exceeded max_dynamic_waves "
                f"({self._max_dynamic_waves}); check for non-deterministic dynamic yields"
            )
            workflow.logger.warning(msg)
            self._set_outcome(task_id, TaskStatus.FAILED, msg)
            return False

        self._set_outcome(task_id, TaskStatus.PENDING_DYNAMIC)
        dep_results = await asyncio.gather(*(self._ensure(d) for d in yielded_deps))
        if not all(dep_results):
            self._set_outcome(
                task_id,
                TaskStatus.UPSTREAM_FAILED,
                f"Dynamic dependency failed for {task_id}",
            )
            return False
        return True

    async def _execute_task(self, spec: TaskSpec) -> bool:
        task_id = spec.task_id()
        (
            run_retry_policy,
            task_timeout_seconds,
            task_heartbeat_timeout_seconds,
        ) = self._build_run_execution_policy(spec)

        # 0. Compute cascading Merkle version hash when versioned.
        ok, effective_version = await self._resolve_version_or_fail(spec)
        if not ok:
            return False

        run_queue = self._task_queue_for(spec)

        # 1. Backward pruning: skip upstream traversal if already complete.
        ok, is_complete = await self._check_complete_or_fail(
            spec, effective_version, run_queue
        )
        if not ok:
            return False
        if is_complete:
            workflow.logger.debug("Pruning already-complete task %s", task_id)
            self._set_outcome(task_id, TaskStatus.ALREADY_DONE)
            return True

        # 2. Discover static dependencies and fan out.
        if not await self._discover_and_run_static_deps(spec):
            return False

        # Fail fast if the task requires logical resources but no manager is configured.
        if spec.config.resources and not self._resource_manager_id:
            msg = (
                f"Task {task_id} declares resources {dict(spec.config.resources)}, "
                "but no resource_manager_id is configured on this DAG run."
            )
            workflow.logger.warning(msg)
            self._set_outcome(task_id, TaskStatus.FAILED, msg)
            return False

        # 3. Execute run() across dynamic yield waves, releasing both worker
        #    activity slots and resource leases while yielded dependencies run.
        resolved_dep_ids: list[str] = []
        resolved_dep_set: set[str] = set()
        prior_progress: dict[str, Any] | None = None
        wave = 0

        while True:
            run_result = await self._run_activity_wave(
                spec,
                effective_version=effective_version,
                run_queue=run_queue,
                run_retry_policy=run_retry_policy,
                task_timeout_seconds=task_timeout_seconds,
                task_heartbeat_timeout_seconds=task_heartbeat_timeout_seconds,
                resolved_dep_ids=resolved_dep_ids,
                prior_progress=prior_progress,
                wave=wave,
            )
            if run_result is None:
                return False
            if run_result.done:
                break

            if run_result.progress is not None:
                prior_progress = run_result.progress

            wave += 1
            if not await self._register_and_run_dynamic_deps(
                task_id, run_result.yielded_deps, wave
            ):
                return False

            for dep in run_result.yielded_deps:
                dep_id = dep.task_id()
                if dep_id not in resolved_dep_set:
                    resolved_dep_set.add(dep_id)
                    resolved_dep_ids.append(dep_id)

        self._set_outcome(task_id, TaskStatus.SUCCEEDED)
        return True

    @workflow.query
    def get_summary(self) -> ExecutionSummary:
        """Return a live snapshot of all task outcomes in this DAG run."""
        return ExecutionSummary(
            root_task_id=self._root_task_id,
            outcomes={
                tid: TaskOutcome(o.task_id, o.status, o.error)
                for tid, o in self._outcomes.items()
            },
        )

    @workflow.query
    def get_dag_snapshot(self) -> DAGSnapshot:
        """Return the complete live DAG graph, task metadata, and outcomes."""
        wf_queue = workflow.info().task_queue
        nodes: dict[str, TaskNodeSnapshot] = {}
        for tid, outcome in self._outcomes.items():
            spec = self._specs.get(tid)
            if spec is not None:
                effective_queue = (
                    spec.config.task_queue
                    if spec.config.task_queue is not None
                    else wf_queue
                )
                nodes[tid] = TaskNodeSnapshot(
                    task_id=tid,
                    label=self._labels.get(tid, spec.display_name()),
                    class_name=spec.class_name,
                    module=spec.module,
                    params=dict(spec.params),
                    status=outcome.status,
                    error=outcome.error,
                    error_traceback=self._error_tracebacks.get(tid),
                    task_queue=effective_queue,
                    resources=dict(spec.config.resources),
                    version=spec.config.version,
                    effective_version=self._effective_versions.get(tid),
                    started_at=self._started_at.get(tid),
                    finished_at=self._finished_at.get(tid),
                    is_dynamic=tid in self._dynamic_tasks,
                )
            else:
                nodes[tid] = TaskNodeSnapshot(
                    task_id=tid,
                    label=self._labels.get(tid, tid),
                    class_name=tid,
                    module="",
                    status=outcome.status,
                    error=outcome.error,
                    error_traceback=self._error_tracebacks.get(tid),
                    task_queue=wf_queue,
                    started_at=self._started_at.get(tid),
                    finished_at=self._finished_at.get(tid),
                    is_dynamic=tid in self._dynamic_tasks,
                )

        edges: list[DAGEdge] = []
        for parent_id in sorted(self._edges):
            for dep_id in sorted(self._edges[parent_id]):
                edges.append(
                    DAGEdge(
                        source=parent_id,
                        target=dep_id,
                        dynamic=(parent_id, dep_id) in self._dynamic_edges,
                    )
                )

        return DAGSnapshot(
            root_task_id=self._root_task_id,
            nodes=nodes,
            edges=edges,
            resource_manager_id=self._resource_manager_id,
        )
