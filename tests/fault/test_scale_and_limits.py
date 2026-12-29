"""Scalability, Temporal history/payload limit, and structural edge-case tests."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
import time
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    LocalTarget,
    RunOptions,
    Task,
    TaskStatus,
    create_worker,
    extract_summary_from_error,
    run_task,
    start_backfill_workflow,
)
from gooigi.models import DAGSnapshot
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGWorkflow

from ._helpers import measure_history_stats

# Temporal server hard limits for reference
_TEMPORAL_MAX_HISTORY_EVENTS = 51_200
_TEMPORAL_MAX_PAYLOAD_BYTES = 2 * 1024 * 1024  # 2 MB


@dataclass(frozen=True)
class _FastLeaf(Task):
    idx: int
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/leaf_{self.idx}.txt")

    def run(self) -> None:
        self.output().write_text(str(self.idx))


@dataclass(frozen=True)
class _WideFanoutRoot(Task):
    count: int
    work_dir: str

    def requires(self) -> list[Task]:
        return [_FastLeaf(idx=i, work_dir=self.work_dir) for i in range(self.count)]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/wide_root_{self.count}.txt")

    def run(self) -> None:
        self.output().write_text(f"ok:{self.count}")


@dataclass(frozen=True)
class _ChainTask(Task):
    depth: int
    work_dir: str

    def requires(self) -> list[Task]:
        if self.depth <= 0:
            return []
        return [_ChainTask(depth=self.depth - 1, work_dir=self.work_dir)]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/chain_{self.depth}.txt")

    def run(self) -> None:
        self.output().write_text(str(self.depth))


@dataclass(frozen=True)
class _PartitionLeaf(Task):
    day: date
    shard: int
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/p_{self.day.isoformat()}_{self.shard}.txt")

    def run(self) -> None:
        self.output().write_text(f"{self.day.isoformat()}:{self.shard}")


@dataclass(frozen=True)
class _PartitionMiniDag(Task):
    day: date
    shards: int
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            _PartitionLeaf(day=self.day, shard=i, work_dir=self.work_dir)
            for i in range(self.shards)
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/p_{self.day.isoformat()}_root.txt")

    def run(self) -> None:
        self.output().write_text("done")


@dataclass(frozen=True)
class _VerboseFailLeaf(Task):
    idx: int
    payload_chars: int = 3800

    def run(self) -> None:
        detail = f"fail-{self.idx}-" + ("E" * self.payload_chars)
        raise RuntimeError(detail)


@dataclass(frozen=True)
class _MassFailureRoot(Task):
    count: int
    payload_chars: int = 3800

    def requires(self) -> list[Task]:
        return [
            _VerboseFailLeaf(idx=i, payload_chars=self.payload_chars)
            for i in range(self.count)
        ]

    def run(self) -> None:
        pass


@dataclass(frozen=True)
class _GoodSibling(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/good_sibling.txt")

    def run(self) -> None:
        self.output().write_text("good")


@dataclass(frozen=True)
class _StaticCycleRoot(Task):
    work_dir: str

    def requires(self) -> list[Task]:
        # First sibling is valid; second sibling creates a self-cycle.
        return [_GoodSibling(work_dir=self.work_dir), self]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/static_cycle_root.txt")

    def run(self) -> None:
        self.output().write_text("unreachable")


@pytest.mark.scale
async def test_wide_fanout_dag_250_tasks_within_temporal_limits(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """250-way fan-out DAG completes cleanly with healthy history/payload headroom."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"scale-250-{run_key}"
    wf_id = f"scale-fanout-250-{run_key}"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=64,
        max_concurrent_workflow_tasks=32,
    ):
        t0 = time.monotonic()
        summary = await asyncio.wait_for(
            run_task(
                temporal_env.client,
                _WideFanoutRoot(count=250, work_dir=str(tmp_path)),
                workflow_id=wf_id,
                options=RunOptions(task_queue=queue),
            ),
            timeout=90.0,
        )
        elapsed = time.monotonic() - t0

        assert summary.succeeded()
        assert len(summary.outcomes) == 251
        assert elapsed < 60.0, f"250-task fan-out took too long: {elapsed:.2f}s"

        stats = await measure_history_stats(temporal_env.client, wf_id)
        assert stats.event_count < _TEMPORAL_MAX_HISTORY_EVENTS // 4, (
            f"History event count too high for 250 tasks: {stats.event_count}"
        )
        assert stats.max_single_payload_bytes < _TEMPORAL_MAX_PAYLOAD_BYTES // 4, (
            f"Max single event payload too large: {stats.max_single_payload_bytes} B"
        )

        # Verify get_dag_snapshot query stays fast and below Temporal's 2s/2MB limits
        handle = temporal_env.client.get_workflow_handle(wf_id)
        q0 = time.monotonic()
        snap: DAGSnapshot = await handle.query(
            DAGWorkflow.get_dag_snapshot, rpc_timeout=timedelta(seconds=2)
        )
        q_elapsed = time.monotonic() - q0
        assert len(snap.nodes) == 251
        assert len(snap.edges) == 250
        assert q_elapsed < 2.0


@pytest.mark.scale
async def test_wide_fanout_dag_1000_tasks_completes_without_limit_breach(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """1,000-way fan-out DAG probes pending-activity limits, WFT timeouts, and O(N^2) churn.

    Production invariant: a 1,000-task DAG must complete without hitting Temporal's
    pending-activity cap, command-payload limit, or Workflow Task timeouts.
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"scale-1000-{run_key}"
    wf_id = f"scale-fanout-1000-{run_key}"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=64,
        max_concurrent_workflow_tasks=32,
    ):
        summary = await asyncio.wait_for(
            run_task(
                temporal_env.client,
                _WideFanoutRoot(count=1000, work_dir=str(tmp_path)),
                workflow_id=wf_id,
                options=RunOptions(task_queue=queue),
            ),
            timeout=120.0,
        )

        assert summary.succeeded()
        assert len(summary.outcomes) == 1001

        stats = await measure_history_stats(temporal_env.client, wf_id)
        assert stats.event_count < _TEMPORAL_MAX_HISTORY_EVENTS
        assert stats.max_single_payload_bytes < _TEMPORAL_MAX_PAYLOAD_BYTES

        handle = temporal_env.client.get_workflow_handle(wf_id)
        snap: DAGSnapshot = await handle.query(
            DAGWorkflow.get_dag_snapshot, rpc_timeout=timedelta(seconds=3)
        )
        assert len(snap.nodes) == 1001


@pytest.mark.scale
async def test_deep_chain_dag_60_levels_and_o1_pruning(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """60-level sequential chain completes and prunes in O(1) on subsequent re-run."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"scale-chain-{run_key}"
    wf1 = f"scale-chain-1-{run_key}"
    wf2 = f"scale-chain-2-{run_key}"
    root = _ChainTask(depth=60, work_dir=str(tmp_path))

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=16,
    ):
        s1 = await asyncio.wait_for(
            run_task(
                temporal_env.client,
                root,
                workflow_id=wf1,
                options=RunOptions(task_queue=queue),
            ),
            timeout=60.0,
        )
        assert s1.succeeded()
        assert len(s1.outcomes) == 61

        # Re-run must prune at the root without traversing the 60 upstream levels
        s2 = await asyncio.wait_for(
            run_task(
                temporal_env.client,
                root,
                workflow_id=wf2,
                options=RunOptions(task_queue=queue),
            ),
            timeout=15.0,
        )
        assert s2.succeeded()
        assert len(s2.outcomes) == 1
        assert (
            s2.outcomes[TaskSpec.from_task(root).task_id()].status
            == TaskStatus.ALREADY_DONE
        )


@pytest.mark.scale
async def test_large_backfill_80_partitions_payload_and_history_bounds(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """80-partition backfill (each a 5-task mini-DAG = 480 tasks) checks BackfillStatus growth."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"scale-bf-80-{run_key}"
    bf_id = f"scale-bf-80-{run_key}"
    base = date(2026, 1, 1)
    tasks = [
        _PartitionMiniDag(
            day=base + timedelta(days=i), shards=5, work_dir=str(tmp_path)
        )
        for i in range(80)
    ]

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=64,
        max_concurrent_workflow_tasks=32,
    ):
        handle = await start_backfill_workflow(
            temporal_env.client,
            tasks,
            options=RunOptions(task_queue=queue),
            max_concurrency=10,
            workflow_id=bf_id,
        )
        status = await asyncio.wait_for(handle.result(), timeout=120.0)

    assert status.total == 80
    assert status.succeeded == 80
    assert status.failed == 0

    stats = await measure_history_stats(temporal_env.client, bf_id)
    assert stats.event_count < _TEMPORAL_MAX_HISTORY_EVENTS
    # If 80 partitions already produce >256KB in BackfillStatus, a 700-day backfill
    # will breach Temporal's 2MB payload limit!
    assert stats.max_single_payload_bytes < _TEMPORAL_MAX_PAYLOAD_BYTES // 8, (
        f"BackfillStatus single-event payload is already "
        f"{stats.max_single_payload_bytes:,} bytes for 80 5-task partitions "
        f"(projects to >2MB at ~{80 * _TEMPORAL_MAX_PAYLOAD_BYTES // max(1, stats.max_single_payload_bytes)} partitions)"
    )


@pytest.mark.fault
@pytest.mark.scale
async def test_mass_failure_summary_payload_stays_within_temporal_2mb_limit(
    temporal_env: WorkflowEnvironment,
) -> None:
    """600 failing tasks with 3.8KB errors each must still fail cleanly with DAGFailed,
    NOT crash Temporal with PayloadSizeExceeded!

    Without aggregate bounding on ExecutionSummary error payloads, 600 * ~3.8KB = ~2.3MB
    exceeds Temporal's 2MB payload limit and breaks workflow completion/failure reporting.
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-mass-fail-{run_key}"
    wf_id = f"mass-fail-600-{run_key}"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=64,
        max_concurrent_workflow_tasks=32,
    ):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    _MassFailureRoot(count=600, payload_chars=3800),
                    workflow_id=wf_id,
                    options=RunOptions(task_queue=queue, max_attempts=1),
                ),
                timeout=90.0,
            )

        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None, (
            f"Expected structured DAGFailed summary, got: {exc_info.value.cause!r}"
        )
        assert summary.has_failures()
        assert len(summary.outcomes) == 601

        stats = await measure_history_stats(temporal_env.client, wf_id)
        assert stats.max_single_payload_bytes < _TEMPORAL_MAX_PAYLOAD_BYTES


@pytest.mark.fault
async def test_static_cycle_with_preceding_siblings_leaves_no_dangling_edges(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """When requires() returns [GoodSibling, SelfCycle], DAGSnapshot must have zero dangling edges."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-static-cycle-{run_key}"
    wf_id = f"static-cycle-{run_key}"
    root = _StaticCycleRoot(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        summary = await run_task(
            temporal_env.client,
            root,
            workflow_id=wf_id,
            options=RunOptions(task_queue=queue, fail_workflow_on_task_error=False),
        )
        assert summary.has_failures()

        handle = temporal_env.client.get_workflow_handle(wf_id)
        snap: DAGSnapshot = await handle.query(DAGWorkflow.get_dag_snapshot)

    dangling = [
        (e.source, e.target)
        for e in snap.edges
        if e.source not in snap.nodes or e.target not in snap.nodes
    ]
    assert dangling == [], f"Found dangling edges pointing to missing nodes: {dangling}"


@pytest.mark.scale
async def test_backfill_continue_as_new_rotates_cleanly_across_batches(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """BackfillWorkflow rotates cleanly via Continue-As-New when partitions exceed batch size."""
    from gooigi.backfill import BackfillInput, BackfillWorkflow

    run_key = uuid.uuid4().hex[:8]
    queue = f"scale-bf-can-{run_key}"
    bf_id = f"scale-bf-can-{run_key}"
    base = date(2026, 4, 1)
    specs = [
        TaskSpec.from_task(
            _PartitionMiniDag(
                day=base + timedelta(days=i), shards=1, work_dir=str(tmp_path)
            )
        )
        for i in range(12)
    ]

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=16,
    ):
        handle = await temporal_env.client.start_workflow(
            BackfillWorkflow.run,
            BackfillInput(
                tasks=specs,
                max_concurrency=3,
                continue_as_new_batch_size=5,
            ),
            id=bf_id,
            task_queue=queue,
        )
        initial_run_id = handle.first_execution_run_id
        status = await asyncio.wait_for(handle.result(), timeout=30.0)
        final_desc = await temporal_env.client.get_workflow_handle(bf_id).describe()

    assert status.total == 12
    assert status.completed == 12
    assert status.succeeded == 12
    assert status.failed == 0
    assert len(status.results) == 12
    assert final_desc.run_id != initial_run_id, (
        "Expected BackfillWorkflow to Continue-As-New"
    )
