"""Durable date/partition backfill orchestration as a Temporal Workflow."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field, replace
from datetime import timedelta

from temporalio import workflow
from temporalio.common import RetryPolicy, WorkflowIDReusePolicy
from temporalio.exceptions import (
    ActivityError,
    ApplicationError,
    ChildWorkflowError,
    WorkflowAlreadyStartedError,
)
from temporalio.workflow import ParentClosePolicy

from gooigi._formatting import (
    coerce_execution_summary,
    format_dag_static_summary,
    truncate_text,
)
from gooigi.models import ExecutionSummary, TaskOutcome, TaskStatus
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow

_MAX_BACKFILL_OUTCOMES = 2_000
_MAX_BACKFILL_ERROR_CHARS_TOTAL = 400_000
_DEFAULT_CAN_BATCH_SIZE = 500


@dataclass
class _BackfillContinuation:
    """Internal progress state carried across Continue-As-New generations."""

    start_index: int = 0
    total_partitions: int = 0
    completed: int = 0
    succeeded: int = 0
    failed: int = 0
    failed_ids: list[str] = field(default_factory=list)
    results: dict[str, ExecutionSummary] = field(default_factory=dict)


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
            using `WorkflowIDReusePolicy.ALLOW_DUPLICATE_FAILED_ONLY`. Already-
            completed partitions are recorded as `ALREADY_DONE`, while
            currently-running duplicate partitions are awaited to observe their
            true final outcome.
        workflow_id_prefix: Prefix for child `DAGWorkflow` IDs.
        force: If `True`, bypass `is_complete()` pruning on each partition's root task.
        force_upstream: If `True`, bypass `is_complete()` pruning on each partition's
            root task and all non-`ExternalTask` upstream tasks.
        max_concurrent_tasks: Optional per-child DAG concurrency cap forwarded
            to `DAGRunInput.max_concurrent_tasks`.
        continue_as_new_batch_size: Maximum number of partitions processed per
            workflow generation before rotating via Continue-As-New.
    """

    tasks: list[TaskSpec]
    max_concurrency: int = 4
    resource_manager_id: str | None = None
    fail_workflow_on_task_error: bool = True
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
    force_upstream: bool = False
    max_concurrent_tasks: int | None = 256
    continue_as_new_batch_size: int = _DEFAULT_CAN_BATCH_SIZE
    _continuation: _BackfillContinuation | None = None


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


def _bound_backfill_results(
    results: dict[str, ExecutionSummary],
) -> dict[str, ExecutionSummary]:
    """Keep aggregate ``BackfillStatus.results`` safely under Temporal's 2 MB limit."""
    total_outcomes = sum(len(s.outcomes) for s in results.values())
    num_errors = sum(
        1 for s in results.values() for o in s.outcomes.values() if o.error
    )
    per_err_cap = (
        max(80, _MAX_BACKFILL_ERROR_CHARS_TOTAL // num_errors)
        if num_errors > 0
        else 4096
    )
    needs_error_trim = any(
        o.error and len(o.error) > per_err_cap
        for s in results.values()
        for o in s.outcomes.values()
    )
    if total_outcomes <= _MAX_BACKFILL_OUTCOMES and not needs_error_trim:
        return dict(results)

    compact_to_important = total_outcomes > _MAX_BACKFILL_OUTCOMES
    bounded: dict[str, ExecutionSummary] = {}
    for tid, summary in results.items():
        items = summary.outcomes.items()
        if compact_to_important:
            kept = {
                k: v
                for k, v in items
                if k == summary.root_task_id
                or v.status in (TaskStatus.FAILED, TaskStatus.UPSTREAM_FAILED)
            }
            items = kept.items()
        bounded[tid] = ExecutionSummary(
            root_task_id=summary.root_task_id,
            outcomes={
                k: TaskOutcome(
                    task_id=o.task_id,
                    status=o.status,
                    error=truncate_text(o.error, per_err_cap),
                    label=o.label,
                    started_at=o.started_at,
                    finished_at=o.finished_at,
                )
                for k, o in items
            },
            started_at=summary.started_at,
            finished_at=summary.finished_at,
        )
    return bounded


@workflow.defn
class BackfillWorkflow:
    """Durable workflow executing a batch of partition DAGs with bounded concurrency.

    Survives caller disconnects, process crashes, and worker restarts. Cancelling
    the backfill cancels active child `DAGWorkflow` runs via
    `ParentClosePolicy.REQUEST_CANCEL`. Automatically rotates via Continue-As-New
    on very large backfills to stay well below Temporal's 51,200-event history limit.
    """

    @workflow.init
    def __init__(self, config: BackfillInput) -> None:
        cont = config._continuation
        self._start_index = cont.start_index if cont is not None else 0
        self._unique_tasks = (
            list(config.tasks) if cont is not None else _dedupe_specs(config.tasks)
        )
        self._total = (
            cont.total_partitions if cont is not None else len(self._unique_tasks)
        )
        self._completed = cont.completed if cont is not None else 0
        self._succeeded = cont.succeeded if cont is not None else 0
        self._failed = cont.failed if cont is not None else 0
        self._running = 0
        self._results: dict[str, ExecutionSummary] = (
            {tid: coerce_execution_summary(s) for tid, s in cont.results.items()}
            if cont is not None
            else {}
        )
        self._failed_ids: set[str] = set(cont.failed_ids) if cont is not None else set()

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
            results=_bound_backfill_results(self._results),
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
        batch_limit = max(1, config.continue_as_new_batch_size)
        batch = self._unique_tasks[:batch_limit]
        remaining = self._unique_tasks[batch_limit:]

        semaphore = asyncio.Semaphore(config.max_concurrency)
        parent_wf_id = workflow.info().workflow_id

        async def _run_partition(idx: int, spec: TaskSpec) -> None:
            tid = spec.task_id()
            digest = tid.rsplit(":", 1)[-1]
            global_idx = self._start_index + idx
            if config.deduplicate:
                child_id = f"{config.workflow_id_prefix}-{spec.class_name}-{digest}"
            else:
                child_id = f"{parent_wf_id}-p{global_idx}-{spec.class_name}-{digest}"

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
                force_upstream=config.force_upstream,
                max_concurrent_tasks=config.max_concurrent_tasks,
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
                                and not config.force
                                and not config.force_upstream
                                else WorkflowIDReusePolicy.ALLOW_DUPLICATE
                            ),
                        )
                    )
                    summary = coerce_execution_summary(raw_summary)
                except WorkflowAlreadyStartedError:
                    if config.deduplicate:
                        try:
                            raw_existing: ExecutionSummary = (
                                await workflow.execute_activity(
                                    "await_existing_dag_workflow",
                                    args=[child_id, tid],
                                    start_to_close_timeout=timedelta(
                                        seconds=max(
                                            config.activity_timeout_seconds,
                                            config.resource_acquire_timeout_seconds,
                                        )
                                    ),
                                    heartbeat_timeout=timedelta(
                                        seconds=config.heartbeat_timeout_seconds
                                    ),
                                    retry_policy=RetryPolicy(
                                        maximum_attempts=max(
                                            3, config.check_max_attempts
                                        )
                                    ),
                                    result_type=ExecutionSummary,
                                    summary=f"await existing {spec.display_name()}",
                                )
                            )
                            summary = coerce_execution_summary(raw_existing)
                        except ActivityError as act_err:
                            summary = ExecutionSummary(
                                root_task_id=tid,
                                outcomes={
                                    tid: TaskOutcome(
                                        task_id=tid,
                                        status=TaskStatus.FAILED,
                                        error=str(act_err.cause or act_err),
                                    )
                                },
                            )
                    else:
                        summary = ExecutionSummary(
                            root_task_id=tid,
                            outcomes={
                                tid: TaskOutcome(
                                    task_id=tid,
                                    status=TaskStatus.FAILED,
                                    error=f"WorkflowAlreadyStartedError: {child_id}",
                                )
                            },
                        )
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
            *(_run_partition(idx, spec) for idx, spec in enumerate(batch))
        )

        if remaining:
            next_input = replace(
                config,
                tasks=remaining,
                _continuation=_BackfillContinuation(
                    start_index=self._start_index + len(batch),
                    total_partitions=self._total,
                    completed=self._completed,
                    succeeded=self._succeeded,
                    failed=self._failed,
                    failed_ids=sorted(self._failed_ids),
                    results=_bound_backfill_results(self._results),
                ),
            )
            workflow.continue_as_new(next_input)

        return self.get_status()
