"""Core Luigi DAG interpreter implemented as a Temporal Workflow."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy
from temporalio.exceptions import ActivityError, ApplicationError

from temporal_luigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from temporal_luigi.spec import TaskSpec


@dataclass
class DAGRunInput:
    """Input configuration for `LuigiDAGWorkflow`."""

    root: TaskSpec
    resource_manager_id: str | None = None
    fail_workflow_on_task_error: bool = True
    max_attempts: int = 1
    activity_timeout_seconds: int = 3600
    heartbeat_timeout_seconds: int = 30


def _format_activity_error(err: ActivityError) -> str:
    cause = err.cause
    if isinstance(cause, ApplicationError):
        if cause.type:
            return f"{cause.type}: {cause.message}"
        return cause.message
    return str(cause or err)


@workflow.defn
class LuigiDAGWorkflow:
    """Durable DAG interpreter mirroring Luigi's backward traversal semantics.

    Key properties:

    - **Backward traversal with pruning**: skips upstream work if `complete()` is `True`.
    - **Diamond deduplication**: shared upstream tasks run at most once per DAG run.
    - **Dynamic dependencies**: tasks may `yield` new dependencies mid-`run()`
      via the `add_dynamic_deps` Workflow Update (with cycle validation).
    - **Fault isolation**: independent branches continue even when a sibling fails.
    - **Live observability**: `get_summary` Query + live Temporal UI Current Details.
    """

    @workflow.init
    def __init__(self, config: DAGRunInput) -> None:
        self._config = config
        self._root_task_id: str = config.root.task_id()
        self._in_flight: dict[str, asyncio.Task[bool]] = {}
        self._edges: dict[str, set[str]] = {}
        self._labels: dict[str, str] = {}
        self._outcomes: dict[str, TaskOutcome] = {}
        self._resource_manager_id: str | None = config.resource_manager_id
        self._max_attempts: int = config.max_attempts
        self._activity_timeout_seconds: int = config.activity_timeout_seconds
        self._heartbeat_timeout_seconds: int = config.heartbeat_timeout_seconds

    @workflow.run
    async def run(self, config: DAGRunInput) -> ExecutionSummary:
        """Execute the DAG rooted at `config.root` and return its `ExecutionSummary`."""
        await self._ensure(config.root)
        summary = self.get_summary()

        if config.fail_workflow_on_task_error and summary.has_failures():
            raise ApplicationError(
                summary.format_ascii(),
                summary,
                type="LuigiDAGFailed",
                non_retryable=True,
            )

        return summary

    def _set_outcome(
        self, task_id: str, status: TaskStatus, error: str | None = None
    ) -> None:
        self._outcomes[task_id] = TaskOutcome(
            task_id=task_id, status=status, error=error
        )
        self._update_current_details()

    def _update_current_details(self) -> None:
        """Publish live Markdown task status + DAG edges to Temporal Web UI."""
        summary = self.get_summary()
        counts = summary.counts()
        pills = " | ".join(
            f"**{status.value}:** {count}"
            for status, count in counts.items()
            if count > 0
        )

        lines = [
            f"### Luigi DAG ({len(self._outcomes)} tasks)",
            "",
            pills or "_Initializing..._",
            "",
            "| Task | Status | Error |",
            "|---|---|---|",
        ]
        for tid, outcome in self._outcomes.items():
            label = self._labels.get(tid, tid)
            err = (outcome.error or "").replace("|", "\\|").replace("\n", " ")
            lines.append(f"| `{label}` | `{outcome.status.value}` | {err} |")

        if self._edges:
            lines.extend(["", "### Dependencies", ""])
            for parent_id, deps in self._edges.items():
                if not deps:
                    continue
                p_label = self._labels.get(parent_id, parent_id)
                dep_labels = ", ".join(
                    f"`{self._labels.get(d, d)}`" for d in sorted(deps)
                )
                lines.append(f"- `{p_label}` -> {dep_labels}")

        workflow.set_current_details("\n".join(lines))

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

    def _ensure(self, spec: TaskSpec) -> asyncio.Task[bool]:
        """Schedule `spec` once and return its shared `asyncio.Task` handle."""
        task_id = spec.task_id()
        if task_id not in self._in_flight:
            self._labels[task_id] = spec.display_name()
            self._set_outcome(task_id, TaskStatus.PENDING)
            self._in_flight[task_id] = asyncio.create_task(self._execute_task(spec))
        return self._in_flight[task_id]

    async def _execute_task(self, spec: TaskSpec) -> bool:
        task_id = spec.task_id()
        label = spec.display_name()
        retry_policy = RetryPolicy(maximum_attempts=self._max_attempts)

        # 1. Backward pruning: skip upstream traversal if already complete.
        try:
            is_complete: bool = await workflow.execute_activity(
                "luigi_is_complete",
                spec,
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=retry_policy,
                result_type=bool,
                summary=f"complete? {label}",
            )
        except ActivityError as err:
            error_msg = _format_activity_error(err)
            workflow.logger.warning(
                "complete() check failed for %s: %s", task_id, error_msg
            )
            self._set_outcome(task_id, TaskStatus.FAILED, error_msg)
            return False

        if is_complete:
            workflow.logger.debug("Pruning already-complete task %s", task_id)
            self._set_outcome(task_id, TaskStatus.ALREADY_DONE)
            return True

        # 2. Discover static dependencies and fan out concurrently.
        try:
            deps: list[TaskSpec] = await workflow.execute_activity(
                "luigi_requires",
                spec,
                start_to_close_timeout=timedelta(seconds=60),
                retry_policy=retry_policy,
                result_type=list[TaskSpec],
                summary=f"requires {label}",
            )
        except ActivityError as err:
            error_msg = _format_activity_error(err)
            workflow.logger.warning("requires() failed for %s: %s", task_id, error_msg)
            self._set_outcome(task_id, TaskStatus.FAILED, error_msg)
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

        # 3. Acquire optional logical resources and execute luigi_run.
        self._set_outcome(task_id, TaskStatus.RUNNING)
        run_queue = (
            spec.task_queue
            if spec.task_queue != "default"
            else workflow.info().task_queue
        )
        lease_id = f"{workflow.info().workflow_id}:{task_id}"
        acquired = False

        try:
            if spec.resources and self._resource_manager_id:
                await workflow.execute_activity(
                    "acquire_resources",
                    args=[self._resource_manager_id, lease_id, spec.resources],
                    start_to_close_timeout=timedelta(
                        seconds=self._activity_timeout_seconds
                    ),
                    heartbeat_timeout=timedelta(
                        seconds=self._heartbeat_timeout_seconds
                    ),
                    retry_policy=RetryPolicy(maximum_attempts=3),
                    summary=f"acquire {spec.resources} for {label}",
                )
                acquired = True

            await workflow.execute_activity(
                "luigi_run",
                spec,
                task_queue=run_queue,
                start_to_close_timeout=timedelta(
                    seconds=self._activity_timeout_seconds
                ),
                heartbeat_timeout=timedelta(seconds=self._heartbeat_timeout_seconds),
                retry_policy=retry_policy,
                summary=f"run {label}",
            )
        except ActivityError as err:
            cause = err.cause
            if isinstance(cause, ApplicationError) and cause.type == "UpstreamFailed":
                self._set_outcome(task_id, TaskStatus.UPSTREAM_FAILED, cause.message)
            else:
                error_msg = _format_activity_error(err)
                workflow.logger.warning("Task %s failed: %s", task_id, error_msg)
                self._set_outcome(task_id, TaskStatus.FAILED, error_msg)
            return False
        finally:
            if acquired and self._resource_manager_id:
                rm_handle = workflow.get_external_workflow_handle(
                    self._resource_manager_id
                )
                await rm_handle.signal("release", lease_id)

        self._set_outcome(task_id, TaskStatus.SUCCEEDED)
        return True

    @workflow.update
    async def add_dynamic_deps(self, parent_id: str, deps: list[TaskSpec]) -> bool:
        """Schedule dynamic dependencies yielded mid-`run()` by `parent_id`."""
        for dep in deps:
            dep_id = dep.task_id()
            self._labels.setdefault(dep_id, dep.display_name())
            self._edges.setdefault(parent_id, set()).add(dep_id)

        if not deps:
            return True

        workflow.logger.debug(
            "Scheduling %d dynamic dependency(ies) for %s", len(deps), parent_id
        )
        self._update_current_details()
        results = await asyncio.gather(*(self._ensure(d) for d in deps))
        return all(results)

    @add_dynamic_deps.validator
    def validate_dynamic_deps(self, parent_id: str, deps: list[TaskSpec]) -> None:
        """Reject dynamic dependencies that would introduce a cycle in the DAG."""
        for dep in deps:
            dep_id = dep.task_id()
            if self._would_create_cycle(parent_id, dep_id):
                raise ValueError(
                    f"Cycle detected while adding dynamic dependency: {parent_id} -> {dep_id}"
                )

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
