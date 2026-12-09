"""Tests for dynamic ``yield`` dependencies and cycle rejection via Workflow Updates."""

from __future__ import annotations

from collections.abc import Generator, Sequence
from dataclasses import dataclass
from pathlib import Path
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from temporal_luigi import (
    LocalTarget,
    LuigiTask,
    TaskSpec,
    TaskStatus,
    create_worker,
    extract_summary_from_error,
    run_task,
)


@dataclass(frozen=True)
class DynamicLeaf(LuigiTask):
    name: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/leaf_{self.name}.txt")

    def run(self) -> None:
        self.output().write_text(f"val:{self.name}")


@dataclass(frozen=True)
class DynamicParent(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dynamic_parent.txt")

    def run(self) -> Generator[LuigiTask | Sequence[LuigiTask], None, None]:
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
class SelfCycleTask(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/self_cycle.txt")

    def run(self) -> Generator[LuigiTask, None, None]:
        yield self


@dataclass(frozen=True)
class AncestorCycleChild(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/cycle_child.txt")

    def run(self) -> Generator[LuigiTask, None, None]:
        yield AncestorCycleRoot(work_dir=self.work_dir)


@dataclass(frozen=True)
class AncestorCycleRoot(LuigiTask):
    work_dir: str

    def requires(self) -> LuigiTask:
        return AncestorCycleChild(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/cycle_root.txt")

    def run(self) -> None:
        self.output().write_text("unreachable")


@dataclass(frozen=True)
class FailingDynamicDep(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/failing_dep.txt")

    def run(self) -> None:
        raise RuntimeError("dynamic dep exploded")


@dataclass(frozen=True)
class DynamicParentWithFailingDep(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/parent_fail.txt")

    def run(self) -> Generator[LuigiTask, None, None]:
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
        summary = await run_task(temporal_env.client, parent, task_queue=queue)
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
            await run_task(temporal_env.client, task, task_queue=queue)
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
            await run_task(temporal_env.client, root, task_queue=queue)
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
            await run_task(temporal_env.client, parent, task_queue=queue)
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
