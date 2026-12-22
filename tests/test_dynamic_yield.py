"""Tests for dynamic ``yield`` dependencies, slot release, and cycle rejection."""

from __future__ import annotations

import asyncio
from collections.abc import Generator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
import threading
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    ExecutionSummary,
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    TaskStatus,
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    run_task,
)
from gooigi.resources import ResourceManagerWorkflow, ResourceState
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow


@dataclass(frozen=True)
class DynamicLeaf(Task):
    name: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/leaf_{self.name}.txt")

    def run(self) -> None:
        self.output().write_text(f"val:{self.name}")


@dataclass(frozen=True)
class DynamicParent(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dynamic_parent.txt")

    def run(self) -> Generator[Task | Sequence[Task], None, None]:
        # First yield a single task
        first = DynamicLeaf(name="alpha", work_dir=self.work_dir)
        yield first
        first_data = first.output().read_text()

        # Then yield a batch of tasks concurrently
        batch = [
            DynamicLeaf(name="beta", work_dir=self.work_dir),
            DynamicLeaf(name="gamma", work_dir=self.work_dir),
        ]
        yield batch

        batch_data = ",".join(t.output().read_text() for t in batch)
        self.output().write_text(f"{first_data}|{batch_data}")


@dataclass(frozen=True)
class SelfCycleTask(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/self_cycle.txt")

    def run(self) -> Generator[Task, None, None]:
        yield self


@dataclass(frozen=True)
class AncestorCycleChild(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/cycle_child.txt")

    def run(self) -> Generator[Task, None, None]:
        yield AncestorCycleRoot(work_dir=self.work_dir)


@dataclass(frozen=True)
class AncestorCycleRoot(Task):
    work_dir: str

    def requires(self) -> Task:
        return AncestorCycleChild(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/cycle_root.txt")

    def run(self) -> None:
        self.output().write_text("unreachable")


@dataclass(frozen=True)
class FailingDynamicDep(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/failing_dep.txt")

    def run(self) -> None:
        raise RuntimeError("dynamic dep exploded")


@dataclass(frozen=True)
class DynamicParentWithFailingDep(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/parent_fail.txt")

    def run(self) -> Generator[Task, None, None]:
        yield FailingDynamicDep(work_dir=self.work_dir)
        self.output().write_text("should never be written")


async def test_dynamic_yield_single_and_batch(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"dynamic-q-{uuid.uuid4().hex[:8]}"
    parent = DynamicParent(work_dir=str(tmp_path))

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        summary = await run_task(
            temporal_env.client, parent, options=RunOptions(task_queue=queue)
        )
        assert summary.succeeded()
        assert len(summary.outcomes) == 4
        assert all(o.status == TaskStatus.SUCCEEDED for o in summary.outcomes.values())
        assert parent.output().read_text() == "val:alpha|val:beta,val:gamma"


async def test_dynamic_yield_self_cycle_rejected_by_validator(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"cycle-self-q-{uuid.uuid4().hex[:8]}"
    task = SelfCycleTask(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client, task, options=RunOptions(task_queue=queue)
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        assert summary.has_failures()
        tid = TaskSpec.from_task(task).task_id()
        outcome = summary.outcomes[tid]
        assert outcome.status == TaskStatus.FAILED
        assert outcome.error is not None
        assert "Cycle detected" in outcome.error


async def test_dynamic_yield_ancestor_cycle_rejected_by_validator(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"cycle-anc-q-{uuid.uuid4().hex[:8]}"
    root = AncestorCycleRoot(work_dir=str(tmp_path))
    child = AncestorCycleChild(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client, root, options=RunOptions(task_queue=queue)
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        assert summary.has_failures()

        child_outcome = summary.outcomes[TaskSpec.from_task(child).task_id()]
        root_outcome = summary.outcomes[TaskSpec.from_task(root).task_id()]

        assert child_outcome.status == TaskStatus.FAILED
        assert child_outcome.error is not None
        assert "Cycle detected" in child_outcome.error
        assert root_outcome.status == TaskStatus.UPSTREAM_FAILED


async def test_dynamic_yield_dependency_failure_propagates(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"dyn-fail-q-{uuid.uuid4().hex[:8]}"
    parent = DynamicParentWithFailingDep(work_dir=str(tmp_path))
    dep = FailingDynamicDep(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client, parent, options=RunOptions(task_queue=queue)
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        assert summary.has_failures()
        assert (
            summary.outcomes[TaskSpec.from_task(dep).task_id()].status
            == TaskStatus.FAILED
        )
        assert (
            summary.outcomes[TaskSpec.from_task(parent).task_id()].status
            == TaskStatus.UPSTREAM_FAILED
        )
        assert not parent.output().exists()


_FIB_LOCK = threading.Lock()
_FIB_CALLS: dict[str, int] = {}


@dataclass(frozen=True)
class FibTask(Task):
    n: int
    work_dir: str
    run_key: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/fib_{self.n}.json")

    def run(self) -> Generator[list[Task], list[LocalTarget], None]:
        with _FIB_LOCK:
            key = f"{self.run_key}:{self.n}"
            _FIB_CALLS[key] = _FIB_CALLS.get(key, 0) + 1

        if self.n <= 1:
            self.output().write_json(self.n)
            return

        # Yield dynamic upstream tasks and directly unpack their output Targets!
        a_out, b_out = yield [
            FibTask(n=self.n - 1, work_dir=self.work_dir, run_key=self.run_key),
            FibTask(n=self.n - 2, work_dir=self.work_dir, run_key=self.run_key),
        ]
        self.output().write_json(a_out.read_json() + b_out.read_json())


async def test_recursive_fibonacci_dynamic_yield_dedup_and_single_slot_no_deadlock(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"fib-q-{run_key}"
    root = FibTask(n=6, work_dir=str(tmp_path), run_key=run_key)

    # max_concurrent_activities=1 proves dynamic yield releases the Temporal
    # worker activity slot while waiting for child tasks (zero deadlock!).
    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
        max_concurrent_activities=1,
    ):
        summary = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=queue)
        )
        assert summary.succeeded()
        # fib(6) = 8, and diamond dedup ensures 7 unique tasks (not 25!)
        assert root.output().read_json() == 8
        assert len(summary.outcomes) == 7
        # Leaf tasks run once; non-leaf tasks enter twice (wave 0 yield + wave 1 finish)
        assert _FIB_CALLS[f"{run_key}:0"] == 1
        assert _FIB_CALLS[f"{run_key}:1"] == 1
        for i in range(2, 7):
            assert _FIB_CALLS[f"{run_key}:{i}"] == 2


_GATES: dict[str, tuple[threading.Event, threading.Event]] = {}
_CHECKPOINT_COMPUTE_CALLS: dict[str, int] = {}
_CLEANUP_COUNT: dict[str, int] = {}


@dataclass(frozen=True)
class GatedDynamicChild(Task):
    gate_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gated_child_{self.gate_key}.txt")

    def run(self) -> None:
        started, release = _GATES[self.gate_key]
        started.set()
        release.wait(timeout=15.0)
        self.output().write_text("child-ok")


@dataclass(frozen=True)
class PendingDynamicParent(Task):
    gate_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/pending_parent_{self.gate_key}.txt")

    def run(self) -> Generator[Task, LocalTarget, None]:
        try:
            child_out = yield GatedDynamicChild(
                gate_key=self.gate_key, work_dir=self.work_dir
            )
            self.output().write_text(f"parent:{child_out.read_text()}")
        finally:
            _CLEANUP_COUNT[self.gate_key] = _CLEANUP_COUNT.get(self.gate_key, 0) + 1


async def test_dynamic_yield_reports_pending_dynamic_status_and_runs_finally(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    gate_key = uuid.uuid4().hex[:8]
    queue = f"pend-dyn-q-{gate_key}"
    started = threading.Event()
    release = threading.Event()
    _GATES[gate_key] = (started, release)

    parent = PendingDynamicParent(gate_key=gate_key, work_dir=str(tmp_path))
    parent_id = TaskSpec.from_task(parent).task_id()
    child_id = TaskSpec.from_task(
        GatedDynamicChild(gate_key=gate_key, work_dir=str(tmp_path))
    ).task_id()

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=1,
    ):
        try:
            handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(root=TaskSpec.from_task(parent)),
                id=f"pend-dyn-wf-{gate_key}",
                task_queue=queue,
            )

            # Child starts executing ONLY because parent released its single activity slot
            assert await asyncio.to_thread(started.wait, 10.0)

            # Parent generator's finally block ran when wave 0 closed
            assert _CLEANUP_COUNT[gate_key] == 1

            # Live workflow query reports parent as PENDING_DYNAMIC and child as RUNNING
            live_summary: ExecutionSummary = await handle.query(DAGWorkflow.get_summary)
            assert live_summary.outcomes[parent_id].status == TaskStatus.PENDING_DYNAMIC
            assert live_summary.outcomes[child_id].status == TaskStatus.RUNNING
            ascii_summary = live_summary.format_ascii()
            assert "1 PENDING_DYNAMIC:" in ascii_summary
            assert "in flight" in ascii_summary

            release.set()
            final_summary: ExecutionSummary = await handle.result()
            assert final_summary.succeeded()
            assert final_summary.outcomes[parent_id].status == TaskStatus.SUCCEEDED
            assert parent.output().read_text() == "parent:child-ok"
            # finally ran once on wave 0 close and once on wave 1 completion
            assert _CLEANUP_COUNT[gate_key] == 2
        finally:
            release.set()


@dataclass(frozen=True)
class GpuDynamicChild(Task):
    work_dir: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(resources={"gpu": 1}))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_dyn_child.txt")

    def run(self) -> None:
        self.output().write_text("gpu-child-done")


@dataclass(frozen=True)
class GpuDynamicParent(Task):
    work_dir: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(resources={"gpu": 1}))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_dyn_parent.txt")

    def run(self) -> Generator[Task, LocalTarget, None]:
        child_out = yield GpuDynamicChild(work_dir=self.work_dir)
        self.output().write_text(f"gpu-parent:{child_out.read_text()}")


async def test_dynamic_yield_releases_logical_resource_lease_no_deadlock(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"gpu-dyn-q-{run_key}"
    rm_id = f"rm-gpu-dyn-{run_key}"
    parent = GpuDynamicParent(work_dir=str(tmp_path))

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        rm_handle = await ensure_resource_manager(
            temporal_env.client,
            capacity={"gpu": 1},
            workflow_id=rm_id,
            task_queue=queue,
        )
        summary = await run_task(
            temporal_env.client,
            parent,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )
        assert summary.succeeded()
        assert parent.output().read_text() == "gpu-parent:gpu-child-done"

        state: ResourceState = await rm_handle.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}


@dataclass(frozen=True)
class CheckpointedDynamicParent(Task):
    run_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/ckpt_dyn_parent.json")

    def run(self) -> Generator[list[Task], list[LocalTarget], None]:
        plan = self.get_last_checkpoint()
        if plan is None:
            _CHECKPOINT_COMPUTE_CALLS[self.run_key] = (
                _CHECKPOINT_COMPUTE_CALLS.get(self.run_key, 0) + 1
            )
            plan = {"shards": ["x", "y"]}
            self.set_checkpoint(plan)

        outs = yield [
            DynamicLeaf(name=s, work_dir=self.work_dir) for s in plan["shards"]
        ]
        self.output().write_json(
            {"plan": plan, "values": [o.read_text() for o in outs]}
        )


async def test_dynamic_yield_preserves_durable_checkpoint_across_waves(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ckpt-dyn-q-{run_key}"
    parent = CheckpointedDynamicParent(run_key=run_key, work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        summary = await run_task(
            temporal_env.client, parent, options=RunOptions(task_queue=queue)
        )
        assert summary.succeeded()
        # Pre-yield planning ran only ONCE because the checkpoint carried into wave 2!
        assert _CHECKPOINT_COMPUTE_CALLS[run_key] == 1
        assert parent.output().read_json() == {
            "plan": {"shards": ["x", "y"]},
            "values": ["val:x", "val:y"],
        }


_NONDET_COUNTER: dict[str, int] = {}


@dataclass(frozen=True)
class NonDeterministicYieldTask(Task):
    run_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/nondet.txt")

    def run(self) -> Generator[Task, LocalTarget, None]:
        idx = _NONDET_COUNTER.get(self.run_key, 0)
        _NONDET_COUNTER[self.run_key] = idx + 1
        yield DynamicLeaf(name=f"nondet_{self.run_key}_{idx}", work_dir=self.work_dir)
        self.output().write_text("unreachable")


async def test_dynamic_yield_exceeding_max_waves_fails_cleanly(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"max-waves-q-{run_key}"
    task = NonDeterministicYieldTask(run_key=run_key, work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client,
                task,
                options=RunOptions(task_queue=queue, max_dynamic_waves=2),
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        outcome = summary.outcomes[TaskSpec.from_task(task).task_id()]
        assert outcome.status == TaskStatus.FAILED
        assert outcome.error is not None
        assert "max_dynamic_waves" in outcome.error
