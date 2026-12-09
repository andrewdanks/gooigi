"""Tests for Diamond DAG deduplication, backward pruning, and task queue routing."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
import threading
import uuid

from temporalio.testing import ActivityEnvironment, WorkflowEnvironment

from temporal_luigi import (
    LocalTarget,
    LuigiActivities,
    LuigiTask,
    TaskConfig,
    TaskSpec,
    TaskStatus,
    create_worker,
    run_task,
)

_LOCK = threading.Lock()
_RUN_COUNTS: dict[str, int] = {}


def _record_run(name: str) -> None:
    with _LOCK:
        _RUN_COUNTS[name] = _RUN_COUNTS.get(name, 0) + 1


@dataclass(frozen=True)
class TaskA(LuigiTask):
    work_dir: str
    run_key: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/a.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:A")
        self.output().write_text("A")


@dataclass(frozen=True)
class TaskB(LuigiTask):
    work_dir: str
    run_key: str

    def requires(self) -> LuigiTask:
        return TaskA(work_dir=self.work_dir, run_key=self.run_key)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/b.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:B")
        a_val = TaskA(work_dir=self.work_dir, run_key=self.run_key).output().read_text()
        self.output().write_text(f"B({a_val})")


@dataclass(frozen=True)
class TaskC(LuigiTask):
    work_dir: str
    run_key: str

    def requires(self) -> LuigiTask:
        return TaskA(work_dir=self.work_dir, run_key=self.run_key)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/c.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:C")
        a_val = TaskA(work_dir=self.work_dir, run_key=self.run_key).output().read_text()
        self.output().write_text(f"C({a_val})")


@dataclass(frozen=True)
class DiamondRoot(LuigiTask):
    work_dir: str
    run_key: str

    def requires(self) -> list[LuigiTask]:
        return [
            TaskB(work_dir=self.work_dir, run_key=self.run_key),
            TaskC(work_dir=self.work_dir, run_key=self.run_key),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/root.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:Root")
        b_val = TaskB(work_dir=self.work_dir, run_key=self.run_key).output().read_text()
        c_val = TaskC(work_dir=self.work_dir, run_key=self.run_key).output().read_text()
        self.output().write_text(f"Root({b_val},{c_val})")


@dataclass(frozen=True)
class GpuWorkerTask(LuigiTask):
    work_dir: str
    config = TaskConfig(task_queue="gpu-pool")

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_out.txt")

    def run(self) -> None:
        self.output().write_text("computed-on-gpu")


@dataclass(frozen=True)
class CpuConsumerTask(LuigiTask):
    work_dir: str

    def requires(self) -> LuigiTask:
        return GpuWorkerTask(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/cpu_out.txt")

    def run(self) -> None:
        gpu_val = GpuWorkerTask(work_dir=self.work_dir).output().read_text()
        self.output().write_text(f"consumed:{gpu_val}")


async def test_diamond_dag_deduplication_and_idempotency(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"diamond-q-{run_key}"
    root = DiamondRoot(work_dir=str(tmp_path), run_key=run_key)

    async with create_worker(temporal_env.client, task_queue=queue):
        # First run: Root -> [B, C] -> A. Shared upstream A must run exactly once.
        summary1 = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary1.succeeded()
        assert len(summary1.outcomes) == 4
        assert all(o.status == TaskStatus.SUCCEEDED for o in summary1.outcomes.values())
        assert _RUN_COUNTS[f"{run_key}:A"] == 1
        assert _RUN_COUNTS[f"{run_key}:B"] == 1
        assert _RUN_COUNTS[f"{run_key}:C"] == 1
        assert _RUN_COUNTS[f"{run_key}:Root"] == 1
        assert root.output().read_text() == "Root(B(A),C(A))"

        # Second run: Root is already complete -> pruned immediately, no upstream runs.
        summary2 = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary2.succeeded()
        root_id = TaskSpec.from_task(root).task_id()
        assert list(summary2.outcomes.keys()) == [root_id]
        assert summary2.outcomes[root_id].status == TaskStatus.ALREADY_DONE
        assert _RUN_COUNTS[f"{run_key}:A"] == 1
        assert _RUN_COUNTS[f"{run_key}:B"] == 1
        assert _RUN_COUNTS[f"{run_key}:C"] == 1
        assert _RUN_COUNTS[f"{run_key}:Root"] == 1


async def test_task_queue_routing_to_specialized_worker_pool(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    default_q = f"default-q-{uuid.uuid4().hex[:8]}"
    root = CpuConsumerTask(work_dir=str(tmp_path))

    async with (
        create_worker(temporal_env.client, task_queue=default_q),
        create_worker(
            temporal_env.client,
            task_queue="gpu-pool",
            include_workflows=False,
        ),
    ):
        summary = await run_task(temporal_env.client, root, task_queue=default_q)
        assert summary.succeeded()
        assert len(summary.outcomes) == 2
        assert root.output().read_text() == "consumed:computed-on-gpu"


async def test_run_activity_idempotency_guard_skips_when_already_complete(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    task = TaskA(work_dir=str(tmp_path), run_key=run_key)
    # Simulate output already materialized by a prior crashed attempt or concurrent DAG
    task.output().write_text("already-materialized")

    activities = LuigiActivities(temporal_env.client)
    act_env = ActivityEnvironment()
    await act_env.run(activities.run, TaskSpec.from_task(task))

    assert _RUN_COUNTS.get(f"{run_key}:A", 0) == 0
    assert task.output().read_text() == "already-materialized"


@dataclass(frozen=True)
class MultiOutputProducer(LuigiTask):
    work_dir: str

    def output(self) -> dict[str, LocalTarget]:
        return {
            "meta": LocalTarget(f"{self.work_dir}/meta.json"),
            "payload": LocalTarget(f"{self.work_dir}/payload.json"),
        }

    def run(self) -> None:
        outputs = self.output()
        outputs["meta"].write_json({"version": 2})
        outputs["payload"].write_json({"items": [10, 20, 30]})


@dataclass(frozen=True)
class DictRequiresConsumer(LuigiTask):
    work_dir: str

    def requires(self) -> dict[str, LuigiTask]:
        return {"upstream": MultiOutputProducer(work_dir=self.work_dir)}

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/combined.json")

    def run(self) -> None:
        upstream_outputs = self.input()["upstream"]
        meta = upstream_outputs["meta"].read_json()
        payload = upstream_outputs["payload"].read_json()
        self.output().write_json(
            {"version": meta["version"], "total": sum(payload["items"])}
        )


@dataclass(frozen=True)
class FlakyRetryingTask(LuigiTask):
    work_dir: str
    run_key: str
    config = TaskConfig(
        max_attempts=3,
        retry_initial_interval_seconds=0.05,
        timeout_seconds=30,
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/flaky.json")

    def run(self) -> None:
        _record_run(f"{self.run_key}:flaky")
        attempt_num = _RUN_COUNTS[f"{self.run_key}:flaky"]
        if attempt_num < 3:
            raise RuntimeError(f"transient failure #{attempt_num}")
        self.output().write_json({"succeeded_on_attempt": attempt_num})


async def test_input_dict_requires_and_multi_target_output(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"input-q-{uuid.uuid4().hex[:8]}"
    root = DictRequiresConsumer(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        summary = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary.succeeded()
        assert root.output().read_json() == {"version": 2, "total": 60}


async def test_per_task_retry_and_timeout_overrides(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"retry-q-{run_key}"
    task = FlakyRetryingTask(work_dir=str(tmp_path), run_key=run_key)

    async with create_worker(temporal_env.client, task_queue=queue):
        # Workflow default max_attempts=1, but FlakyRetryingTask overrides to 3.
        summary = await run_task(
            temporal_env.client, task, task_queue=queue, max_attempts=1
        )
        assert summary.succeeded()
        assert _RUN_COUNTS[f"{run_key}:flaky"] == 3
        assert task.output().read_json() == {"succeeded_on_attempt": 3}


class DagEnv(StrEnum):
    DEV = "dev"
    PROD = "prod"


@dataclass(frozen=True)
class DateWindow:
    start: date
    span: timedelta


@dataclass(frozen=True)
class TypedExtractTask(LuigiTask):
    work_dir: Path
    window: DateWindow
    as_of: datetime
    env: DagEnv

    def output(self) -> LocalTarget:
        return LocalTarget(
            str(self.work_dir / f"extract_{self.window.start.isoformat()}.json")
        )

    def run(self) -> None:
        end = self.window.start + self.window.span
        self.output().write_json(
            {
                "start": self.window.start.isoformat(),
                "end": end.isoformat(),
                "as_of": self.as_of.astimezone(UTC).isoformat(),
                "env": self.env.value,
            }
        )


@dataclass(frozen=True)
class TypedRollupTask(LuigiTask):
    work_dir: Path
    run_date: date
    as_of: datetime
    env: DagEnv = DagEnv.PROD

    def requires(self) -> LuigiTask:
        return TypedExtractTask(
            work_dir=self.work_dir,
            window=DateWindow(start=self.run_date, span=timedelta(days=3)),
            as_of=self.as_of,
            env=self.env,
        )

    def output(self) -> LocalTarget:
        return LocalTarget(
            str(self.work_dir / f"rollup_{self.run_date.isoformat()}.json")
        )

    def run(self) -> None:
        extracted = self.input().read_json()
        self.output().write_json({"rollup_for": self.run_date.isoformat(), **extracted})


async def test_dag_execution_with_date_datetime_timedelta_enum_and_nested_dataclass(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"typed-dag-q-{uuid.uuid4().hex[:8]}"
    root = TypedRollupTask(
        work_dir=tmp_path,
        run_date=date(2026, 3, 10),
        as_of=datetime(2026, 3, 10, 12, 0, tzinfo=UTC),
    )

    async with create_worker(temporal_env.client, task_queue=queue):
        summary = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary.succeeded()
        assert len(summary.tasks_by_status(TaskStatus.SUCCEEDED)) == 2
        assert root.output().read_json() == {
            "rollup_for": "2026-03-10",
            "start": "2026-03-10",
            "end": "2026-03-13",
            "as_of": "2026-03-10T12:00:00+00:00",
            "env": "prod",
        }
