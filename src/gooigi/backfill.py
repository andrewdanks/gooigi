"""Durable date/partition backfill orchestration as a Temporal Workflow."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field

from temporalio import workflow
from temporalio.common import WorkflowIDReusePolicy
from temporalio.exceptions import ApplicationError, ChildWorkflowError
from temporalio.workflow import ParentClosePolicy

from gooigi._formatting import coerce_execution_summary, format_dag_static_summary
from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow


@dataclass
class BackfillInput:
    """Input configuration for :class:`BackfillWorkflow`.

    Attributes:
        tasks: Ordered sequence of root partition `TaskSpec`s to execute.
            Duplicate `task_id()` entries are deduplicated automatically.
        max_concurrency: Maximum concurrent child `DAGWorkflow` executions.
        resource_manager_id: Optional `ResourceManagerWorkflow` workflow ID.
        fail_workflow_on_task_error: Whether individual child DAG workflows
            fail when a task fails (child failures are always captured in
            `BackfillStatus.results` so sibling partitions still run).
        max_attempts: Default max attempts for task `run()` activities.
        check_max_attempts: Max attempts for `is_complete()`/`requires()` checks.
        activity_timeout_seconds: Default `run()` start-to-close timeout (s).
        heartbeat_timeout_seconds: Default heartbeat timeout (s).
        max_dynamic_waves: Maximum dynamic `yield` waves per task.
        lease_renew_interval_seconds: Lease renewal interval (s) or `None`.
        resource_acquire_timeout_seconds: Max wait to acquire resources (s).
        deduplicate: Derive deterministic child workflow IDs from task identity
            using `WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY`.
        workflow_id_prefix: Prefix for child `DAGWorkflow` IDs.
        force: If `True`, bypass `is_complete()` pruning on child DAG runs.
    """

    tasks: list[TaskSpec]
    max_concurrency: int = 4
    resource_manager_id: str | None = None
    fail_workflow_on_task_error: bool = False
    max_attempts: int = 1
    check_max_attempts: int = 3
    activity_timeout_seconds: int = 3600
    heartbeat_timeout_seconds: int = 30
    max_dynamic_waves: int = 100
    lease_renew_interval_seconds: float | None = 1200.0
    resource_acquire_timeout_seconds: int = 86400
    deduplicate: bool = False
    workflow_id_prefix: str = "gooigi-backfill"
    force: bool = False


@dataclass
class BackfillStatus:
    """Progress and final outcome snapshot of a :class:`BackfillWorkflow`.

    Attributes:
        total: Total number of unique partition tasks scheduled.
        completed: Number of partitions that have finished (succeeded or failed).
        succeeded: Number of partitions with no task failures.
        failed: Number of partitions with one or more failed tasks.
        running: Number of partitions currently executing.
        pending: Number of partitions waiting for a concurrency slot.
        results: Mapping from each partition's `task_id()` to its `ExecutionSummary`.
        failed_task_ids: Sorted list of partition `task_id()`s that failed.
    """

    total: int
    completed: int = 0
    succeeded: int = 0
    failed: int = 0
    running: int = 0
    pending: int = 0
    results: dict[str, ExecutionSummary] = field(default_factory=dict)
    failed_task_ids: list[str] = field(default_factory=list)


def _dedupe_specs(specs: list[TaskSpec]) -> list[TaskSpec]:
    """Deduplicate partition specs by `task_id()`, preserving first-seen order."""
    seen: set[str] = set()
    unique: list[TaskSpec] = []
    for spec in specs:
        tid = spec.task_id()
        if tid in seen:
            continue
        seen.add(tid)
        unique.append(spec)
    return unique


def _extract_child_summary(err: ChildWorkflowError, task_id: str) -> ExecutionSummary:
    cause = err.cause
    if (
        isinstance(cause, ApplicationError)
        and cause.type == "DAGFailed"
        and cause.details
    ):
        try:
            return coerce_execution_summary(cause.details[0])
        except TypeError:
            pass
    msg = str(cause or err)
    return ExecutionSummary(
        root_task_id=task_id,
        outcomes={
            task_id: TaskOutcome(task_id=task_id, status=TaskStatus.FAILED, error=msg)
        },
    )


@workflow.defn
class BackfillWorkflow:
    """Durable workflow executing a batch of partition DAGs with bounded concurrency.

    Survives caller disconnects, process crashes, and worker restarts. Cancelling
    the backfill cancels active child `DAGWorkflow` runs via
    `ParentClosePolicy.REQUEST_CANCEL`.
    """

    @workflow.init
    def __init__(self, config: BackfillInput) -> None:
        self._unique_tasks = _dedupe_specs(config.tasks)
        self._total = len(self._unique_tasks)
        self._completed = 0
        self._succeeded = 0
        self._failed = 0
        self._running = 0
        self._results: dict[str, ExecutionSummary] = {}
        self._failed_ids: set[str] = set()

    def _update_details(self) -> None:
        pending = max(0, self._total - self._completed - self._running)
        workflow.set_current_details(
            "\n".join(
                [
                    f"### Gooigi Backfill ({self._completed}/{self._total})",
                    "",
                    (
                        f"**Succeeded:** {self._succeeded} | "
                        f"**Failed:** {self._failed} | "
                        f"**Running:** {self._running} | "
                        f"**Pending:** {pending}"
                    ),
                ]
            )
        )

    @workflow.query
    def get_status(self) -> BackfillStatus:
        """Return live partition progress and completed execution summaries."""
        pending = max(0, self._total - self._completed - self._running)
        return BackfillStatus(
            total=self._total,
            completed=self._completed,
            succeeded=self._succeeded,
            failed=self._failed,
            running=self._running,
            pending=pending,
            results=dict(self._results),
            failed_task_ids=sorted(self._failed_ids),
        )

    @workflow.run
    async def run(self, config: BackfillInput) -> BackfillStatus:
        """Execute all unique partitions in `config.tasks` with bounded concurrency."""
        if config.max_concurrency < 1:
            raise ApplicationError(
                "max_concurrency must be >= 1",
                type="InvalidBackfillConfig",
                non_retryable=True,
            )

        self._update_details()
        semaphore = asyncio.Semaphore(config.max_concurrency)
        parent_wf_id = workflow.info().workflow_id

        async def _run_partition(idx: int, spec: TaskSpec) -> None:
            tid = spec.task_id()
            digest = tid.rsplit(":", 1)[-1]
            if config.deduplicate:
                child_id = f"{config.workflow_id_prefix}-{spec.class_name}-{digest}"
            else:
                child_id = f"{parent_wf_id}-p{idx}-{spec.class_name}-{digest}"

            dag_input = DAGRunInput(
                root=spec,
                resource_manager_id=config.resource_manager_id,
                fail_workflow_on_task_error=config.fail_workflow_on_task_error,
                max_attempts=config.max_attempts,
                check_max_attempts=config.check_max_attempts,
                activity_timeout_seconds=config.activity_timeout_seconds,
                heartbeat_timeout_seconds=config.heartbeat_timeout_seconds,
                max_dynamic_waves=config.max_dynamic_waves,
                lease_renew_interval_seconds=config.lease_renew_interval_seconds,
                resource_acquire_timeout_seconds=config.resource_acquire_timeout_seconds,
                force=config.force,
            )

            async with semaphore:
                self._running += 1
                self._update_details()
                try:
                    raw_summary: ExecutionSummary = (
                        await workflow.execute_child_workflow(
                            DAGWorkflow.run,
                            dag_input,
                            id=child_id,
                            memo={"gooigi_root": spec.display_name()},
                            static_summary=format_dag_static_summary(spec),
                            parent_close_policy=ParentClosePolicy.REQUEST_CANCEL,
                            id_reuse_policy=(
                                WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY
                                if config.deduplicate
                                else WorkflowIDReusePolicy.ALLOW_DUPLICATE
                            ),
                        )
                    )
                    summary = coerce_execution_summary(raw_summary)
                except ChildWorkflowError as err:
                    summary = _extract_child_summary(err, tid)
                except Exception as err:
                    msg = f"{type(err).__name__}: {err}"
                    summary = ExecutionSummary(
                        root_task_id=tid,
                        outcomes={
                            tid: TaskOutcome(
                                task_id=tid,
                                status=TaskStatus.FAILED,
                                error=msg,
                            )
                        },
                    )
                finally:
                    self._running -= 1

                self._results[tid] = summary
                self._completed += 1
                if summary.has_failures():
                    self._failed += 1
                    self._failed_ids.add(tid)
                else:
                    self._succeeded += 1
                self._update_details()

        await asyncio.gather(
            *(_run_partition(idx, spec) for idx, spec in enumerate(self._unique_tasks))
        )
        return self.get_status()
