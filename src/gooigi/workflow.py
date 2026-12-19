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

_MAX_CURRENT_DETAILS_TASKS = 100
_MAX_CURRENT_DETAILS_EDGES = 100
_SCHEDULED_START_TIME_KEY = SearchAttributeKey.for_datetime(
    "TemporalScheduledStartTime"
)


@dataclass
class DAGRunInput:
    """Input configuration for :class:`DAGWorkflow`."""

    root: TaskSpec
    resource_manager_id: str | None = None
    fail_workflow_on_task_error: bool = True
    max_attempts: int = 1
    check_max_attempts: int = 3
    activity_timeout_seconds: int = 3600
    heartbeat_timeout_seconds: int = 30
    max_dynamic_waves: int = 100
    lease_renew_interval_seconds: float | None = 1200.0
    logical_date_param: str | None = None
    logical_date_format: str = "date"


def _inject_logical_date(spec: TaskSpec, param_name: str, fmt: str) -> TaskSpec:
    """Inject Temporal's scheduled logical timestamp into ``spec.params``."""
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


def _format_activity_traceback(err: ActivityError) -> str | None:
    """Extract a formatted Python stack trace from an ``ActivityError`` failure chain."""
    cur = err.failure
    chain = []
    while cur is not None and (cur.message or cur.stack_trace):
        chain.append(cur)
        cur = cur.cause if cur.HasField("cause") else None
    if not any(item.stack_trace for item in chain):
        return None

    sections: list[str] = []
    for item in reversed(chain):
        err_type = (
            item.application_failure_info.type
            if item.HasField("application_failure_info")
            and item.application_failure_info.type
            else None
        )
        msg = item.message or ""
        header = (
            f"{err_type}: {msg}"
            if err_type and not msg.startswith(f"{err_type}:")
            else msg
        )
        if item.stack_trace:
            sections.append(
                f"Traceback (most recent call last):\n{item.stack_trace.rstrip()}\n{header}"
            )
    return "\n\nCaused by:\n".join(sections) if sections else None


@workflow.defn
class DAGWorkflow:
    """Durable DAG interpreter mirroring Luigi's backward traversal semantics.

    Key properties:
    * Backward traversal with pruning: skips upstream work if ``complete()`` is True.
    * Cascading target versioning: when a task sets ``version``, computes a
      deterministic Merkle hash over ``(task_id, version, upstream_versions)``
      (propagating through unversioned intermediates) so bumping an upstream
      task's version automatically invalidates downstream outputs while leaving
      untouched branches ``ALREADY_DONE``.
    * Diamond deduplication: shared upstream tasks run at most once per DAG run.
    * Dynamic dependencies: tasks may ``yield`` new dependencies mid-``run()``;
      the activity returns ``RunResult(done=False, yielded_deps=...)`` so both
      the worker activity slot and any held logical resources are released
      (marking the parent ``PENDING_DYNAMIC``) while yielded dependencies run
      with cycle validation, then resumes the parent on completion.
    * Fault isolation: independent branches continue even when a sibling fails.
    * Live observability: ``get_summary`` / ``get_dag_snapshot`` Queries +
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
        self._effective_versions: dict[str, str | None] = {}
        self._resource_manager_id: str | None = config.resource_manager_id
        self._max_attempts: int = config.max_attempts
        self._check_max_attempts: int = max(1, config.check_max_attempts)
        self._activity_timeout_seconds: int = config.activity_timeout_seconds
        self._heartbeat_timeout_seconds: int = config.heartbeat_timeout_seconds
        self._max_dynamic_waves: int = config.max_dynamic_waves
        self._lease_renew_interval_seconds: float | None = (
            config.lease_renew_interval_seconds
        )

    @workflow.run
    async def run(self, config: DAGRunInput) -> ExecutionSummary:
        await self._ensure(self._effective_root)
        summary = self.get_summary()

        if config.fail_workflow_on_task_error and summary.has_failures():
            raise ApplicationError(
                summary.format_ascii(),
                summary,
                type="DAGFailed",
                non_retryable=True,
            )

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
        if traceback:
            self._error_tracebacks[task_id] = traceback
        self._outcomes[task_id] = TaskOutcome(
            task_id=task_id, status=status, error=error
        )
        self._update_current_details()

    def _update_current_details(self) -> None:
        """Publish bounded live Markdown task status + DAG edges to Temporal Web UI."""
        summary = self.get_summary()
        counts = summary.counts()
        pills = " | ".join(
            f"**{status.value}:** {count}"
            for status, count in counts.items()
            if count > 0
        )

        total_tasks = len(self._outcomes)
        lines = [
            f"### Gooigi DAG ({total_tasks} tasks)",
            "",
            pills or "_Initializing..._",
            "",
            "| Task | Status | Error |",
            "|---|---|---|",
        ]
        for shown, (tid, outcome) in enumerate(self._outcomes.items()):
            if shown >= _MAX_CURRENT_DETAILS_TASKS:
                remaining = total_tasks - shown
                lines.append(f"| _…and {remaining} more tasks_ | | |")
                break
            label = self._labels.get(tid, tid)
            err = (outcome.error or "").replace("|", "\\|").replace("\n", " ")
            lines.append(f"| `{label}` | `{outcome.status.value}` | {err} |")

        if self._edges:
            lines.extend(["", "### Dependencies", ""])
            edge_lines = 0
            for parent_id, deps in self._edges.items():
                if not deps:
                    continue
                if edge_lines >= _MAX_CURRENT_DETAILS_EDGES:
                    lines.append(
                        "_…additional edges omitted; use Gooigi UI for full graph._"
                    )
                    break
                p_label = self._labels.get(parent_id, parent_id)
                dep_labels = ", ".join(
                    f"`{self._labels.get(d, d)}`" for d in sorted(deps)
                )
                lines.append(f"- `{p_label}` -> {dep_labels}")
                edge_lines += 1

        workflow.set_current_details("\n".join(lines))

    def _would_create_cycle(self, parent_id: str, dep_id: str) -> bool:
        """Return ``True`` if adding edge ``parent_id -> dep_id`` forms a cycle."""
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

    async def _fetch_requires(self, spec: TaskSpec) -> list[TaskSpec]:
        """Fetch and cache ``requires()`` for ``spec``."""
        task_id = spec.task_id()
        if task_id in self._requires_cache:
            return self._requires_cache[task_id]

        deps: list[TaskSpec] = await workflow.execute_activity(
            "requires",
            spec,
            start_to_close_timeout=timedelta(seconds=60),
            retry_policy=RetryPolicy(maximum_attempts=self._check_max_attempts),
            result_type=list[TaskSpec],
            summary=f"requires {spec.display_name()}",
        )
        self._requires_cache[task_id] = deps
        return deps

    async def _resolve_effective_version(
        self,
        spec: TaskSpec,
        visiting: set[str] | None = None,
        *,
        traverse_unversioned: bool = False,
    ) -> str | None:
        """Compute deterministic Merkle version hash across static upstream deps.

        Returns ``None`` if neither ``spec`` nor any static dependency sets
        ``version`` (preserving classic unversioned Luigi semantics). When
        called from a versioned descendant (``traverse_unversioned=True``),
        walks through unversioned intermediate tasks so bumping a versioned
        grandparent still invalidates downstream tasks.
        """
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
            json.dumps(payload, sort_keys=True, separators=(",", ":")).encode("utf-8")
        ).hexdigest()[:16]
        self._effective_versions[task_id] = digest
        return digest

    def _ensure(self, spec: TaskSpec) -> asyncio.Task[bool]:
        """Schedule ``spec`` once and return its shared ``asyncio.Task`` handle."""
        task_id = spec.task_id()
        if task_id not in self._in_flight:
            self._specs[task_id] = spec
            self._labels[task_id] = spec.display_name()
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
        """Periodically renew ``lease_id`` and raise if the lease is lost."""
        if not self._resource_manager_id or interval_seconds <= 0:
            return
        while True:
            await asyncio.sleep(interval_seconds)
            renewed: bool = await workflow.execute_activity(
                "renew_resource_lease",
                args=[self._resource_manager_id, lease_id],
                start_to_close_timeout=timedelta(seconds=30),
                retry_policy=RetryPolicy(maximum_attempts=3),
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

    async def _execute_task(self, spec: TaskSpec) -> bool:
        task_id = spec.task_id()
        label = spec.display_name()
        cfg = spec.config
        check_retry_policy = RetryPolicy(maximum_attempts=self._check_max_attempts)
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
        run_retry_policy = RetryPolicy(
            maximum_attempts=task_max_attempts,
            initial_interval=timedelta(seconds=cfg.retry_initial_interval_seconds),
            backoff_coefficient=cfg.retry_backoff_coefficient,
            non_retryable_error_types=cfg.non_retryable_error_types or None,
        )

        # 0. Compute cascading Merkle version hash when versioned.
        effective_version: str | None = self._effective_versions.get(task_id)
        if effective_version is None and cfg.version is not None:
            try:
                effective_version = await self._resolve_effective_version(spec)
            except ActivityError as err:
                if isinstance(err.cause, CancelledError):
                    raise
                error_msg = _format_activity_error(err)
                workflow.logger.warning(
                    "requires() failed while resolving version for %s: %s",
                    task_id,
                    error_msg,
                )
                self._set_outcome(
                    task_id,
                    TaskStatus.FAILED,
                    error_msg,
                    _format_activity_traceback(err),
                )
                return False
            except ValueError as err:
                workflow.logger.warning("%s", err)
                self._set_outcome(task_id, TaskStatus.FAILED, str(err))
                return False

        # 1. Backward pruning: skip upstream traversal if already complete.
        try:
            is_complete: bool = await workflow.execute_activity(
                "is_complete",
                args=[spec, effective_version],
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=check_retry_policy,
                result_type=bool,
                summary=f"complete? {label}",
            )
        except ActivityError as err:
            if isinstance(err.cause, CancelledError):
                raise
            error_msg = _format_activity_error(err)
            workflow.logger.warning(
                "complete() check failed for %s: %s", task_id, error_msg
            )
            self._set_outcome(
                task_id,
                TaskStatus.FAILED,
                error_msg,
                _format_activity_traceback(err),
            )
            return False

        if is_complete:
            workflow.logger.debug("Pruning already-complete task %s", task_id)
            self._set_outcome(task_id, TaskStatus.ALREADY_DONE)
            return True

        # 2. Discover static dependencies (using cache if version resolution ran) and fan out.
        try:
            deps = await self._fetch_requires(spec)
        except ActivityError as err:
            if isinstance(err.cause, CancelledError):
                raise
            error_msg = _format_activity_error(err)
            workflow.logger.warning("requires() failed for %s: %s", task_id, error_msg)
            self._set_outcome(
                task_id,
                TaskStatus.FAILED,
                error_msg,
                _format_activity_traceback(err),
            )
            return False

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

        # Fail fast if the task requires logical resources but no manager is configured.
        if cfg.resources and not self._resource_manager_id:
            msg = (
                f"Task {task_id} declares resources {dict(cfg.resources)}, "
                "but no resource_manager_id is configured on this DAG run."
            )
            workflow.logger.warning(msg)
            self._set_outcome(task_id, TaskStatus.FAILED, msg)
            return False

        # 3. Execute run() across dynamic yield waves, releasing both Temporal
        #    worker activity slots and logical resource leases whenever the task
        #    suspends on newly yielded dependencies.
        run_queue = (
            cfg.task_queue
            if cfg.task_queue != "default"
            else workflow.info().task_queue
        )
        resolved_dep_ids: list[str] = []
        resolved_dep_set: set[str] = set()
        prior_progress: dict[str, Any] | None = None
        wave = 0

        while True:
            self._set_outcome(task_id, TaskStatus.RUNNING)
            wave_suffix = "" if wave == 0 else f"#w{wave}"
            lease_id = f"{workflow.info().workflow_id}:{task_id}#w{wave}"
            acquire_attempted = False
            renew_task: asyncio.Task[None] | None = None

            try:
                if cfg.resources and self._resource_manager_id:
                    acquire_attempted = True
                    await workflow.execute_activity(
                        "acquire_resources",
                        args=[self._resource_manager_id, lease_id, cfg.resources],
                        activity_id=f"acquire:{task_id}{wave_suffix}",
                        start_to_close_timeout=timedelta(
                            seconds=self._activity_timeout_seconds
                        ),
                        heartbeat_timeout=timedelta(
                            seconds=self._heartbeat_timeout_seconds
                        ),
                        retry_policy=RetryPolicy(maximum_attempts=3),
                        summary=f"acquire {cfg.resources} for {label}",
                    )
                    if (
                        self._lease_renew_interval_seconds is not None
                        and self._lease_renew_interval_seconds > 0
                    ):
                        renew_task = asyncio.create_task(
                            self._renew_lease_loop(
                                lease_id,
                                self._lease_renew_interval_seconds,
                                task_id,
                                label,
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
                        f"run {label}"
                        if wave == 0
                        else f"run {label} (wave {wave + 1})"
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
                else:
                    run_result = await run_handle
            except ActivityError as err:
                if isinstance(err.cause, CancelledError):
                    raise
                error_msg = _format_activity_error(err)
                workflow.logger.warning("Task %s failed: %s", task_id, error_msg)
                self._set_outcome(
                    task_id,
                    TaskStatus.FAILED,
                    error_msg,
                    _format_activity_traceback(err),
                )
                return False
            except ApplicationError as err:
                error_msg = f"{err.type}: {err.message}" if err.type else err.message
                workflow.logger.warning("Task %s failed: %s", task_id, error_msg)
                self._set_outcome(task_id, TaskStatus.FAILED, error_msg)
                return False
            finally:
                if renew_task is not None:
                    renew_task.cancel()
                    with contextlib.suppress(
                        asyncio.CancelledError, ActivityError, ApplicationError
                    ):
                        await renew_task
                if acquire_attempted and self._resource_manager_id:
                    await self._release_lease_shielded(lease_id)

            if run_result.done:
                break

            if run_result.progress is not None:
                prior_progress = run_result.progress

            yielded_deps = run_result.yielded_deps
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

            wave += 1
            if wave > self._max_dynamic_waves:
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

            for dep in yielded_deps:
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
                    if spec.config.task_queue != "default"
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
