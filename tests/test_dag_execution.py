"""Tests for Diamond DAG deduplication, backward pruning, and task queue routing."""

from __future__ import annotations

import asyncio
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
import logging
from pathlib import Path
import threading
import time
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

import pytest
from temporalio.client import ScheduleOverlapPolicy, WorkflowFailureError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment

from gooigi import (
    ExternalTask,
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    TaskStatus,
    WrapperTask,
    connect_client,
    create_worker,
    deterministic_workflow_id,
    extract_summary_from_error,
    param,
    run_backfill,
    run_task,
    schedule_task,
)
from gooigi.activities import GooigiActivities, _normalize_tasks
from gooigi.spec import TaskSpec
from gooigi.task import resolve_task_outputs
from gooigi.workflow import _MAX_ERROR_CHARS, DAGRunInput, DAGWorkflow, _truncate_text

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
        summary1 = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=queue)
        )
        assert summary1.succeeded()
        assert len(summary1.outcomes) == 4
        assert all(o.status == TaskStatus.SUCCEEDED for o in summary1.outcomes.values())
        assert _RUN_COUNTS[f"{run_key}:A"] == 1
        assert _RUN_COUNTS[f"{run_key}:B"] == 1
        assert _RUN_COUNTS[f"{run_key}:C"] == 1
        assert _RUN_COUNTS[f"{run_key}:Root"] == 1
        assert root.output().read_text() == "Root(B(A),C(A))"

        # Second run: Root is already complete -> pruned immediately, no upstream runs.
        summary2 = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=queue)
        )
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
        summary = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=default_q)
        )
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
        summary = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=queue)
        )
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
            temporal_env.client,
            task,
            options=RunOptions(task_queue=queue, max_attempts=1),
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
        summary = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=queue)
        )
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
            await run_task(
                temporal_env.client, root, options=RunOptions(task_queue=queue)
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        ext_id = TaskSpec.from_task(ExternalRawFeed(path=str(raw_file))).task_id()
        assert summary.outcomes[ext_id].status == TaskStatus.FAILED
        assert summary.outcomes[TaskSpec.from_task(root).task_id()].status == (
            TaskStatus.UPSTREAM_FAILED
        )

        raw_file.write_text("hello-feed")
        s2 = await run_task(
            temporal_env.client, root, options=RunOptions(task_queue=queue)
        )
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
        s1 = await run_task(
            temporal_env.client, wrapper, options=RunOptions(task_queue=queue)
        )
        assert s1.succeeded()
        assert wrapper.complete()
        assert (tmp_path / "a.txt").read_text() == "val-a"
        assert (tmp_path / "b.txt").read_text() == "val-b"

        s2 = await run_task(
            temporal_env.client, wrapper, options=RunOptions(task_queue=queue)
        )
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
            await run_task(
                temporal_env.client, t1, options=RunOptions(task_queue=queue)
            )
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
        s2 = await run_task(
            temporal_env.client, t2, options=RunOptions(task_queue=queue)
        )
        assert s2.succeeded()

        t3 = NonRetryableErrorTask(run_key=run_key)
        with pytest.raises(WorkflowFailureError):
            await run_task(
                temporal_env.client, t3, options=RunOptions(task_queue=queue)
            )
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
            max_concurrency=2,
            options=RunOptions(task_queue=queue, fail_workflow_on_task_error=False),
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
        options=RunOptions(task_queue="etl", resource_manager_id="rm-etl"),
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


async def test_connect_client_accepts_custom_runtime_and_rejects_conflict() -> None:
    fake_runtime = MagicMock(name="Runtime")
    fake_client = MagicMock(name="Client")

    with patch(
        "gooigi.worker.Client.connect", new_callable=AsyncMock, return_value=fake_client
    ) as mock_connect:
        result = await connect_client("localhost:7233", runtime=fake_runtime)
        assert result is fake_client
        assert mock_connect.await_args is not None
        assert mock_connect.await_args.kwargs["runtime"] is fake_runtime

    with pytest.raises(
        ValueError, match="Cannot specify both 'runtime' and 'prometheus_bind_address'"
    ):
        await connect_client(
            "localhost:7233",
            runtime=fake_runtime,
            prometheus_bind_address="127.0.0.1:9090",
        )


@dataclass(frozen=True)
class SpecializedQueueLeaf(Task):
    work_dir: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(task_queue="specialized-pool")
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/specialized_leaf.txt")

    def run(self) -> None:
        self.output().write_text("from-specialized-pool")


@dataclass(frozen=True)
class SpecializedQueueTask(Task):
    work_dir: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(task_queue="specialized-pool")
    )

    def requires(self) -> Task:
        return SpecializedQueueLeaf(work_dir=self.work_dir, config=self.config)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/specialized_out.txt")

    def run(self) -> None:
        self.output().write_text(f"wrapped:{self.input().read_text()}")


async def test_is_complete_and_requires_route_to_specialized_task_queue(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    wf_queue = f"wf-q-{run_key}"
    spec_queue = f"spec-q-{run_key}"

    async with (
        create_worker(
            temporal_env.client,
            task_queue=wf_queue,
            allowed_modules=("nonexistent.blocked.pkg",),
        ),
        create_worker(
            temporal_env.client,
            task_queue=spec_queue,
            include_workflows=False,
            allowed_modules=(SpecializedQueueTask.__module__,),
        ),
    ):
        task = SpecializedQueueTask(
            work_dir=str(tmp_path),
            config=TaskConfig(task_queue=spec_queue),
        )
        summary = await run_task(
            temporal_env.client, task, options=RunOptions(task_queue=wf_queue)
        )
        assert summary.succeeded()
        assert task.output().read_text() == "wrapped:from-specialized-pool"


async def test_resolve_spec_routes_to_specialized_task_queue(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    wf_queue = f"wf-res-q-{run_key}"
    spec_queue = f"spec-res-q-{run_key}"

    raw_spec = TaskSpec(
        module=SpecializedQueueLeaf.__module__,
        class_name=SpecializedQueueLeaf.__name__,
        params={"work_dir": str(tmp_path)},
        config=TaskConfig(task_queue=spec_queue),
    )

    async with (
        create_worker(
            temporal_env.client,
            task_queue=wf_queue,
            allowed_modules=("nonexistent.blocked.pkg",),
        ),
        create_worker(
            temporal_env.client,
            task_queue=spec_queue,
            include_workflows=False,
            allowed_modules=(SpecializedQueueLeaf.__module__,),
        ),
    ):
        summary = await temporal_env.client.execute_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=raw_spec,
                resolve_root_spec=True,
                root_config_override={"task_queue": spec_queue},
            ),
            id=f"resolve-queue-{run_key}",
            task_queue=wf_queue,
        )
        assert summary.succeeded()
        assert (
            tmp_path / "specialized_leaf.txt"
        ).read_text() == "from-specialized-pool"


async def test_workflow_deduplicates_concurrent_requires() -> None:
    shared = TaskSpec(module="pkg.mod", class_name="Shared", params={"k": 1})
    wf = DAGWorkflow(DAGRunInput(root=shared))

    requires_calls = 0

    async def _slow_requires(*args: object, **kwargs: object) -> list[TaskSpec]:
        nonlocal requires_calls
        requires_calls += 1
        await asyncio.sleep(0.02)
        return []

    with (
        patch("gooigi.workflow.workflow.execute_activity", side_effect=_slow_requires),
        patch(
            "gooigi.workflow.workflow.info",
            return_value=MagicMock(task_queue="default"),
        ),
    ):
        results = await asyncio.gather(*(wf._fetch_requires(shared) for _ in range(5)))
        assert requires_calls == 1
        assert results == [[], [], [], [], []]


def test_truncate_text_bounds_long_strings() -> None:
    short = "short error"
    assert _truncate_text(short, 50) == short
    assert _truncate_text(None, 50) is None
    huge = "x" * (_MAX_ERROR_CHARS + 500)
    truncated = _truncate_text(huge, _MAX_ERROR_CHARS)
    assert truncated is not None
    assert len(truncated) == _MAX_ERROR_CHARS
    assert truncated.endswith("… [truncated]")


@dataclass(frozen=True)
class LeafItem(Task):
    item: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/leaf_{self.item}.txt")

    def run(self) -> None:
        self.output().write_text(f"val:{self.item}")


@dataclass(frozen=True)
class NestedRequiresTask(Task):
    work_dir: str

    def requires(self) -> Any:
        return {
            "shards": [
                LeafItem(item="a", work_dir=self.work_dir),
                LeafItem(item="b", work_dir=self.work_dir),
            ],
            "meta": LeafItem(item="meta", work_dir=self.work_dir),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/nested_out.txt")

    def run(self) -> None:
        inp = self.input()
        parts = [t.read_text() for t in inp["shards"]] + [inp["meta"].read_text()]
        self.output().write_text("|".join(parts))


def test_nested_requires_normalize_and_resolve_outputs(tmp_path: Path) -> None:
    t = NestedRequiresTask(work_dir=str(tmp_path))
    specs = _normalize_tasks(t.requires())
    assert len(specs) == 3
    resolved = resolve_task_outputs(t.requires())
    assert isinstance(resolved["shards"], list)
    assert len(resolved["shards"]) == 2
    assert isinstance(resolved["shards"][0], LocalTarget)
    assert isinstance(resolved["meta"], LocalTarget)


async def test_nested_requires_end_to_end(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"nested-q-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        task = NestedRequiresTask(work_dir=str(tmp_path))
        summary = await run_task(
            temporal_env.client, task, options=RunOptions(task_queue=queue)
        )
        assert summary.succeeded()
        assert (tmp_path / "nested_out.txt").read_text() == "val:a|val:b|val:meta"


@dataclass(frozen=True)
class ConfiguredRemoteTask(Task):
    work_dir: str
    debug_tag: str = param(default="default", significant=False)
    config = TaskConfig(max_attempts=2, timeout_seconds=123)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/remote_cfg.txt")

    def run(self) -> None:
        self.output().write_text(
            f"timeout={self.config.timeout_seconds},tag={self.debug_tag}"
        )


async def test_resolve_root_spec_hydrates_task_config_on_worker(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"resolve-spec-q-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        raw_spec = TaskSpec(
            module=ConfiguredRemoteTask.__module__,
            class_name=ConfiguredRemoteTask.__name__,
            params={"work_dir": str(tmp_path), "debug_tag": "from-ui"},
            config=TaskConfig(),
            insignificant_params=[],
        )
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(root=raw_spec, resolve_root_spec=True),
            id=f"gooigi-resolve-{uuid.uuid4().hex[:8]}",
            task_queue=queue,
        )
        summary = await handle.result()
        assert summary.succeeded()

        out = LocalTarget(str(tmp_path / "remote_cfg.txt"))
        assert out.read_text() == "timeout=123,tag=from-ui"
        expected_id = TaskSpec.from_task(
            ConfiguredRemoteTask(work_dir=str(tmp_path), debug_tag="different")
        ).task_id()
        assert summary.root_task_id == expected_id


async def test_activities_emit_structured_run_logs(
    temporal_env: WorkflowEnvironment,
    tmp_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    queue = f"log-q-{uuid.uuid4().hex[:8]}"
    with caplog.at_level(logging.INFO, logger="gooigi.activities"):
        async with create_worker(temporal_env.client, task_queue=queue):
            summary = await run_task(
                temporal_env.client,
                LeafItem(item="logged", work_dir=str(tmp_path)),
                options=RunOptions(task_queue=queue),
            )
            assert summary.succeeded()

    messages = [
        rec.getMessage() for rec in caplog.records if rec.name == "gooigi.activities"
    ]
    assert any("Task start task_id=" in m and "workflow_id=" in m for m in messages)
    assert any("Task succeeded task_id=" in m and "duration_s=" in m for m in messages)


@dataclass(frozen=True)
class CustomCompleteNoOutputTask(Task):
    flag_path: str
    should_create: bool = True
    config = TaskConfig(verify_complete=True, max_attempts=2)

    def complete(self) -> bool:
        return Path(self.flag_path).exists()

    def run(self) -> None:
        if self.should_create:
            Path(self.flag_path).write_text("done")


async def test_verify_complete_checks_custom_complete_without_output(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"verify-custom-q-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        missing_flag = str(tmp_path / "never_created.flag")
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client,
                CustomCompleteNoOutputTask(flag_path=missing_flag, should_create=False),
                options=RunOptions(task_queue=queue),
            )
        assert "complete() still returned False" in str(exc_info.value) or (
            exc_info.value.cause is not None
            and "complete() still returned False" in str(exc_info.value.cause)
        )

        ok_flag = str(tmp_path / "created.flag")
        summary = await run_task(
            temporal_env.client,
            CustomCompleteNoOutputTask(flag_path=ok_flag, should_create=True),
            options=RunOptions(task_queue=queue),
        )
        assert summary.succeeded()


_CHECK_ATTEMPTS: dict[str, int] = {}
_THREAD_NAMES: dict[str, str] = {}


@dataclass(frozen=True)
class FlakyChecksTask(Task):
    run_key: str
    work_dir: str
    fail_complete_times: int = 0
    fail_requires_times: int = 0
    fail_run_once: bool = False

    def complete(self) -> bool:
        k = f"{self.run_key}:complete"
        _CHECK_ATTEMPTS[k] = _CHECK_ATTEMPTS.get(k, 0) + 1
        if _CHECK_ATTEMPTS[k] <= self.fail_complete_times:
            raise RuntimeError("transient complete error")
        return self.output().exists()

    def requires(self) -> list[Task]:
        k = f"{self.run_key}:requires"
        _CHECK_ATTEMPTS[k] = _CHECK_ATTEMPTS.get(k, 0) + 1
        if _CHECK_ATTEMPTS[k] <= self.fail_requires_times:
            raise RuntimeError("transient requires error")
        return []

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/flaky_checks_{self.run_key}.txt")

    def run(self) -> None:
        k = f"{self.run_key}:run"
        _CHECK_ATTEMPTS[k] = _CHECK_ATTEMPTS.get(k, 0) + 1
        if self.fail_run_once and _CHECK_ATTEMPTS[k] == 1:
            raise RuntimeError("run failed on attempt 1")
        self.output().write_text("ok")


@dataclass(frozen=True)
class ThreadProbeTask(Task):
    run_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/probe_{self.run_key}.txt")

    def run(self) -> None:
        _THREAD_NAMES[self.run_key] = threading.current_thread().name
        self.set_status_message("running on custom executor")
        self.output().write_text(threading.current_thread().name)


@dataclass(frozen=True)
class ScheduledDateTask(Task):
    work_dir: str
    run_date: date = date(2000, 1, 1)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/sched_{self.run_date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(self.run_date.isoformat())


async def test_is_complete_and_requires_retry_by_default_while_run_defaults_to_1(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"retry-defaults-q-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        # 1. Transient complete() & requires() failures succeed automatically (default check_max_attempts=3)
        t_ok = FlakyChecksTask(
            run_key=f"{run_key}-ok",
            work_dir=str(tmp_path),
            fail_complete_times=1,
            fail_requires_times=1,
            fail_run_once=False,
        )
        summary = await run_task(
            temporal_env.client, t_ok, options=RunOptions(task_queue=queue)
        )
        assert summary.succeeded()
        assert _CHECK_ATTEMPTS[f"{run_key}-ok:complete"] >= 2
        assert _CHECK_ATTEMPTS[f"{run_key}-ok:requires"] == 2

        # 2. run() still defaults to max_attempts=1 and fails on first error
        t_fail = FlakyChecksTask(
            run_key=f"{run_key}-fail",
            work_dir=str(tmp_path),
            fail_run_once=True,
        )
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client, t_fail, options=RunOptions(task_queue=queue)
            )
        summary_fail = extract_summary_from_error(exc_info.value)
        assert summary_fail is not None
        assert _CHECK_ATTEMPTS[f"{run_key}-fail:run"] == 1
        assert (
            summary_fail.outcomes[TaskSpec.from_task(t_fail).task_id()].status
            == TaskStatus.FAILED
        )


async def test_activity_executor_used_for_sync_task_methods(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"exec-q-{run_key}"

    with ThreadPoolExecutor(max_workers=2, thread_name_prefix="gooigi-custom") as pool:
        async with create_worker(
            temporal_env.client, task_queue=queue, activity_executor=pool
        ):
            task = ThreadProbeTask(run_key=run_key, work_dir=str(tmp_path))
            summary = await run_task(
                temporal_env.client, task, options=RunOptions(task_queue=queue)
            )
            assert summary.succeeded()
            assert _THREAD_NAMES[run_key].startswith("gooigi-custom")


async def test_worker_allowed_modules_blocks_disallowed_and_permits_allowed(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"allow-q-{run_key}"
    task = ThreadProbeTask(run_key=f"{run_key}-allow", work_dir=str(tmp_path))

    # Disallowed module fails fast with ModuleNotAllowedError
    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        allowed_modules=("some.other.package",),
    ):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client, task, options=RunOptions(task_queue=queue)
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        outcome = summary.outcomes[TaskSpec.from_task(task).task_id()]
        assert outcome.status == TaskStatus.FAILED
        assert outcome.error is not None
        assert "ModuleNotAllowedError" in outcome.error

    # Allowed module succeeds
    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        allowed_modules=(ThreadProbeTask.__module__,),
    ):
        summary_ok = await run_task(
            temporal_env.client, task, options=RunOptions(task_queue=queue)
        )
        assert summary_ok.succeeded()


async def test_run_task_deduplicate_uses_deterministic_workflow_id(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"dedup-q-{run_key}"
    task = ThreadProbeTask(run_key=run_key, work_dir=str(tmp_path))
    expected_wf_id = deterministic_workflow_id(TaskSpec.from_task(task))

    async with create_worker(temporal_env.client, task_queue=queue):
        s1 = await run_task(
            temporal_env.client,
            task,
            deduplicate=True,
            options=RunOptions(task_queue=queue),
        )
        assert s1.succeeded()
        desc = await temporal_env.client.get_workflow_handle(expected_wf_id).describe()
        assert desc.id == expected_wf_id

        # Second call with deduplicate=True reuses the deterministic ID cleanly
        s2 = await run_task(
            temporal_env.client,
            task,
            deduplicate=True,
            options=RunOptions(task_queue=queue),
        )
        assert s2.succeeded()
        assert s2.counts()[TaskStatus.ALREADY_DONE] == 1


async def test_schedule_task_overlap_policy_and_logical_date_injection(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"sched-q-{run_key}"
    sched_id = f"sched-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        task = ScheduledDateTask(work_dir=str(tmp_path))
        handle = await schedule_task(
            temporal_env.client,
            task,
            schedule_id=sched_id,
            interval=timedelta(hours=24),
            logical_date_param="run_date",
            options=RunOptions(task_queue=queue),
        )
        desc = await handle.describe()
        assert desc.schedule.policy.overlap == ScheduleOverlapPolicy.SKIP
        await handle.delete()

        # Verify DAGWorkflow logical_date_param injects workflow date when executed
        wf_handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=TaskSpec.from_task(task),
                logical_date_param="run_date",
                logical_date_format="date",
            ),
            id=f"gooigi-logical-{run_key}",
            task_queue=queue,
        )
        summary = await wf_handle.result()
        assert summary.succeeded()
        created = list(tmp_path.glob("sched_*.txt"))
        assert len(created) == 1
        assert created[0].read_text() != "2000-01-01"


_CANCEL_STARTED: dict[str, threading.Event] = {}
_CANCEL_OBSERVED: dict[str, threading.Event] = {}


@dataclass(frozen=True)
class CooperativeSyncCancelTask(Task):
    run_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/coop_{self.run_key}.txt")

    def run(self) -> None:
        _CANCEL_STARTED.setdefault(self.run_key, threading.Event()).set()
        deadline = time.monotonic() + 10.0
        while time.monotonic() < deadline:
            if self.is_cancelled():
                _CANCEL_OBSERVED.setdefault(self.run_key, threading.Event()).set()
                return
            time.sleep(0.05)
        self.output().write_text("completed-without-cancel")


async def test_sync_task_is_cancelled_flips_true_on_activity_cancellation(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"coop-cancel-q-{run_key}"
    started = _CANCEL_STARTED.setdefault(run_key, threading.Event())
    observed = _CANCEL_OBSERVED.setdefault(run_key, threading.Event())

    async with create_worker(
        temporal_env.client, task_queue=queue, heartbeat_interval_seconds=0.1
    ):
        task = CooperativeSyncCancelTask(run_key=run_key, work_dir=str(tmp_path))
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=TaskSpec.from_task(task),
                heartbeat_timeout_seconds=2,
            ),
            id=f"gooigi-coop-cancel-{run_key}",
            task_queue=queue,
        )
        assert await asyncio.to_thread(started.wait, 10.0)
        await handle.cancel()
        with pytest.raises(WorkflowFailureError):
            await handle.result()
        assert await asyncio.to_thread(observed.wait, 5.0)
        assert not (tmp_path / f"coop_{run_key}.txt").exists()


@dataclass(frozen=True)
class MetricLeafTask(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/metric_leaf.txt")

    def run(self) -> None:
        self.output().write_text("leaf")


@dataclass(frozen=True)
class MetricParentTask(Task):
    work_dir: str

    def requires(self) -> Task:
        return MetricLeafTask(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/metric_parent.txt")

    def run(self) -> None:
        self.output().write_text(f"parent:{self.input().read_text()}")


@dataclass(frozen=True)
class MetricFailingTask(Task):
    def run(self) -> None:
        raise RuntimeError("metric boom")


async def test_per_task_class_metrics_emitted_for_outcomes_attempts_and_duration(
    tmp_path: Path,
) -> None:
    from temporalio.runtime import MetricBuffer, Runtime, TelemetryConfig

    buf = MetricBuffer(10_000)
    runtime = Runtime(telemetry=TelemetryConfig(metrics=buf))
    queue = f"metrics-q-{uuid.uuid4().hex[:8]}"

    async with (
        await WorkflowEnvironment.start_local(runtime=runtime) as env,
        create_worker(env.client, task_queue=queue),
    ):
        parent = MetricParentTask(work_dir=str(tmp_path))
        first = await run_task(env.client, parent, options=RunOptions(task_queue=queue))
        assert first.succeeded()

        second = await run_task(
            env.client, parent, options=RunOptions(task_queue=queue)
        )
        assert second.succeeded()

        failed = await run_task(
            env.client,
            MetricFailingTask(),
            options=RunOptions(task_queue=queue, fail_workflow_on_task_error=False),
        )
        assert failed.has_failures()

    updates = buf.retrieve_updates()

    outcomes: dict[tuple[str, str], int] = {}
    attempts: dict[tuple[str, str], int] = {}
    durations: set[tuple[str, str]] = set()
    for u in updates:
        task_class = str(u.attributes.get("task_class", ""))
        if u.metric.name == "gooigi_task_outcomes":
            key = (task_class, str(u.attributes.get("status", "")))
            outcomes[key] = outcomes.get(key, 0) + int(u.value)
        elif u.metric.name == "gooigi_task_run_attempts":
            key = (task_class, str(u.attributes.get("outcome", "")))
            attempts[key] = attempts.get(key, 0) + int(u.value)
        elif u.metric.name == "gooigi_task_run_duration":
            durations.add((task_class, str(u.attributes.get("outcome", ""))))

    leaf_cls = f"{MetricLeafTask.__module__}.{MetricLeafTask.__name__}"
    parent_cls = f"{MetricParentTask.__module__}.{MetricParentTask.__name__}"
    fail_cls = f"{MetricFailingTask.__module__}.{MetricFailingTask.__name__}"

    assert outcomes[(leaf_cls, "succeeded")] == 1
    assert outcomes[(parent_cls, "succeeded")] == 1
    assert outcomes[(parent_cls, "already_done")] == 1
    assert outcomes[(fail_cls, "failed")] == 1

    assert attempts[(leaf_cls, "succeeded")] == 1
    assert attempts[(parent_cls, "succeeded")] == 1
    assert attempts[(fail_cls, "failed")] == 1

    assert (leaf_cls, "succeeded") in durations
    assert (parent_cls, "succeeded") in durations
    assert (fail_cls, "failed") in durations


def test_effective_heartbeat_interval_clamps_to_heartbeat_timeout() -> None:
    from gooigi.activities import _effective_heartbeat_interval

    assert _effective_heartbeat_interval(5.0, MagicMock(heartbeat_timeout=None)) == 5.0
    assert (
        _effective_heartbeat_interval(
            5.0, MagicMock(heartbeat_timeout=timedelta(seconds=60))
        )
        == 5.0
    )
    assert (
        _effective_heartbeat_interval(
            5.0, MagicMock(heartbeat_timeout=timedelta(seconds=6))
        )
        == 2.0
    )
    assert (
        _effective_heartbeat_interval(
            5.0, MagicMock(heartbeat_timeout=timedelta(seconds=0.09))
        )
        == 0.05
    )


def test_activities_cache_metric_instruments_per_meter() -> None:
    activities = GooigiActivities(MagicMock())
    fake_counter = MagicMock()
    fake_hist = MagicMock()
    fake_meter = MagicMock()
    fake_meter.create_counter.return_value = fake_counter
    fake_meter.create_histogram_timedelta.return_value = fake_hist

    spec_a = TaskSpec(module="pkg", class_name="A")
    spec_b = TaskSpec(module="pkg", class_name="B")
    with patch("gooigi.activities.activity.metric_meter", return_value=fake_meter):
        activities._record_run_metrics(spec_a, "succeeded", 0.25)
        activities._record_run_metrics(spec_b, "failed", 1.5)
        activities._record_run_metrics(spec_a, "succeeded", 0.5)

    assert fake_meter.create_counter.call_count == 1
    assert fake_meter.create_histogram_timedelta.call_count == 1
    assert fake_counter.add.call_count == 3
    assert fake_hist.record.call_count == 3
    first_call_kwargs = fake_counter.add.call_args_list[0].kwargs
    assert first_call_kwargs["additional_attributes"] == {
        "task_class": "pkg.A",
        "outcome": "succeeded",
    }
