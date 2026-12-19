"""Tests for Diamond DAG deduplication, backward pruning, and task queue routing."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
import threading
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment

from gooigi import (
    ExternalTask,
    GooigiActivities,
    LocalTarget,
    Task,
    TaskConfig,
    TaskSpec,
    TaskStatus,
    WrapperTask,
    connect_client,
    create_worker,
    extract_summary_from_error,
    run_backfill,
    run_task,
    schedule_task,
)

_LOCK = threading.Lock()
_RUN_COUNTS: dict[str, int] = {}


def _record_run(name: str) -> None:
    with _LOCK:
        _RUN_COUNTS[name] = _RUN_COUNTS.get(name, 0) + 1


@dataclass(frozen=True)
class TaskA(Task):
    work_dir: str
    run_key: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/a.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:A")
        self.output().write_text("A")


@dataclass(frozen=True)
class TaskB(Task):
    work_dir: str
    run_key: str

    def requires(self) -> Task:
        return TaskA(work_dir=self.work_dir, run_key=self.run_key)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/b.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:B")
        a_val = TaskA(work_dir=self.work_dir, run_key=self.run_key).output().read_text()
        self.output().write_text(f"B({a_val})")


@dataclass(frozen=True)
class TaskC(Task):
    work_dir: str
    run_key: str

    def requires(self) -> Task:
        return TaskA(work_dir=self.work_dir, run_key=self.run_key)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/c.txt")

    def run(self) -> None:
        _record_run(f"{self.run_key}:C")
        a_val = TaskA(work_dir=self.work_dir, run_key=self.run_key).output().read_text()
        self.output().write_text(f"C({a_val})")


@dataclass(frozen=True)
class DiamondRoot(Task):
    work_dir: str
    run_key: str

    def requires(self) -> list[Task]:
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
class GpuWorkerTask(Task):
    work_dir: str
    config = TaskConfig(task_queue="gpu-pool")

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_out.txt")

    def run(self) -> None:
        self.output().write_text("computed-on-gpu")


@dataclass(frozen=True)
class CpuConsumerTask(Task):
    work_dir: str

    def requires(self) -> Task:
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

    activities = GooigiActivities(temporal_env.client)
    act_env = ActivityEnvironment()
    await act_env.run(activities.run, TaskSpec.from_task(task))

    assert _RUN_COUNTS.get(f"{run_key}:A", 0) == 0
    assert task.output().read_text() == "already-materialized"


@dataclass(frozen=True)
class MultiOutputProducer(Task):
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
class DictRequiresConsumer(Task):
    work_dir: str

    def requires(self) -> dict[str, Task]:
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
class FlakyRetryingTask(Task):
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
class TypedExtractTask(Task):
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
class TypedRollupTask(Task):
    work_dir: Path
    run_date: date
    as_of: datetime
    env: DagEnv = DagEnv.PROD

    def requires(self) -> Task:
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


@dataclass(frozen=True)
class ExternalRawFeed(ExternalTask):
    path: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.path)


@dataclass(frozen=True)
class DownstreamOfExternal(Task):
    raw_path: str
    out_path: str

    def requires(self) -> ExternalRawFeed:
        return ExternalRawFeed(path=self.raw_path)

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_path)

    def run(self) -> None:
        raw = self.input().read_text()
        self.output().write_text(f"processed:{raw}")


async def test_external_task_succeeds_when_present_and_fails_when_missing(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ext-q-{run_key}"
    raw_file = tmp_path / "raw.txt"
    out_file = tmp_path / "out.txt"

    async with create_worker(temporal_env.client, task_queue=queue):
        root = DownstreamOfExternal(raw_path=str(raw_file), out_path=str(out_file))
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(temporal_env.client, root, task_queue=queue)
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        ext_id = TaskSpec.from_task(ExternalRawFeed(path=str(raw_file))).task_id()
        assert summary.outcomes[ext_id].status == TaskStatus.FAILED
        assert summary.outcomes[TaskSpec.from_task(root).task_id()].status == (
            TaskStatus.UPSTREAM_FAILED
        )

        raw_file.write_text("hello-feed")
        s2 = await run_task(temporal_env.client, root, task_queue=queue)
        assert s2.succeeded()
        assert s2.outcomes[ext_id].status == TaskStatus.ALREADY_DONE
        assert out_file.read_text() == "processed:hello-feed"


@dataclass(frozen=True)
class SimpleLeaf(Task):
    path: str
    value: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.path)

    def run(self) -> None:
        self.output().write_text(self.value)


@dataclass(frozen=True)
class AllLeavesWrapper(WrapperTask):
    work_dir: str
    names: tuple[str, ...] = ("a", "b")

    def requires(self) -> list[Task]:
        return [
            SimpleLeaf(path=f"{self.work_dir}/{n}.txt", value=f"val-{n}")
            for n in self.names
        ]


async def test_wrapper_task_completeness_and_execution(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    wrapper = AllLeavesWrapper(work_dir=str(tmp_path))
    assert not wrapper.complete()

    queue = f"wrap-q-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        s1 = await run_task(temporal_env.client, wrapper, task_queue=queue)
        assert s1.succeeded()
        assert wrapper.complete()
        assert (tmp_path / "a.txt").read_text() == "val-a"
        assert (tmp_path / "b.txt").read_text() == "val-b"

        s2 = await run_task(temporal_env.client, wrapper, task_queue=queue)
        assert s2.outcomes[TaskSpec.from_task(wrapper).task_id()].status == (
            TaskStatus.ALREADY_DONE
        )


@dataclass(frozen=True)
class SilentNoOpTask(Task):
    out_path: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(max_attempts=3, verify_complete=True)
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_path)

    def run(self) -> None:
        _record_run(f"noop:{self.out_path}")


@dataclass(frozen=True)
class NonRetryableErrorTask(Task):
    run_key: str
    config = TaskConfig(
        max_attempts=5,
        retry_initial_interval_seconds=0.05,
        non_retryable_error_types=["ValueError"],
    )

    def run(self) -> None:
        _record_run(f"nonretry:{self.run_key}")
        raise ValueError("bad input schema")


async def test_verify_complete_and_non_retryable_errors(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"verify-q-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        p1 = str(tmp_path / "missing1.txt")
        t1 = SilentNoOpTask(out_path=p1)
        with pytest.raises(WorkflowFailureError) as exc1:
            await run_task(temporal_env.client, t1, task_queue=queue)
        s1 = extract_summary_from_error(exc1.value)
        assert s1 is not None
        assert _RUN_COUNTS[f"noop:{p1}"] == 1
        assert "IncompleteTargetError" in (
            s1.outcomes[TaskSpec.from_task(t1).task_id()].error or ""
        )

        p2 = str(tmp_path / "missing2.txt")
        t2 = SilentNoOpTask(
            out_path=p2,
            config=TaskConfig(max_attempts=1, verify_complete=False),
        )
        s2 = await run_task(temporal_env.client, t2, task_queue=queue)
        assert s2.succeeded()

        t3 = NonRetryableErrorTask(run_key=run_key)
        with pytest.raises(WorkflowFailureError):
            await run_task(temporal_env.client, t3, task_queue=queue)
        assert _RUN_COUNTS[f"nonretry:{run_key}"] == 1


async def test_run_backfill_executes_multiple_tasks(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"bf-q-{uuid.uuid4().hex[:8]}"
    tasks = [
        SimpleLeaf(path=str(tmp_path / f"d{i}.txt"), value=f"day-{i}") for i in range(3)
    ]
    async with create_worker(temporal_env.client, task_queue=queue):
        results = await run_backfill(
            temporal_env.client,
            tasks,
            task_queue=queue,
            max_concurrency=2,
        )
    assert len(results) == 3
    assert all(s.succeeded() for s in results.values())
    assert (tmp_path / "d2.txt").read_text() == "day-2"


async def test_schedule_task_creates_temporal_schedule(tmp_path: Path) -> None:
    fake_client = MagicMock()
    fake_handle = MagicMock()
    fake_client.create_schedule = AsyncMock(return_value=fake_handle)

    leaf = SimpleLeaf(path=str(tmp_path / "sched.txt"), value="scheduled")
    handle = await schedule_task(
        fake_client,
        leaf,
        schedule_id="daily-leaf",
        cron_expressions=["0 6 * * *"],
        task_queue="etl",
        resource_manager_id="rm-etl",
    )
    assert handle is fake_handle
    fake_client.create_schedule.assert_awaited_once()
    call_args = fake_client.create_schedule.call_args
    assert call_args.args[0] == "daily-leaf"
    sched = call_args.args[1]
    assert sched.spec.cron_expressions == ["0 6 * * *"]


async def test_connect_client_api_key_enables_tls() -> None:
    with patch("gooigi.worker.Client.connect", new_callable=AsyncMock) as mock_connect:
        await connect_client(
            "ns.acct.tmprl.cloud:7233",
            namespace="ns.acct",
            api_key="secret-token",
        )
        mock_connect.assert_awaited_once()
        kwargs = mock_connect.call_args.kwargs
        assert kwargs["namespace"] == "ns.acct"
        assert kwargs["api_key"] == "secret-token"
        assert kwargs["tls"] is True
