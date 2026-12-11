"""Tests for ``async def`` tasks, async generators, and async Targets."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncGenerator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
import uuid

import pytest
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment

from gooigi import (
    GooigiActivities,
    LocalTarget,
    Target,
    Task,
    TaskConfig,
    TaskSpec,
    TaskStatus,
    create_worker,
    run_task,
)

# ---------------------------------------------------------------------------
# Async coroutine run(), async requires(), async complete(), and ainput()
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AsyncLeafTask(Task):
    name: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/async_leaf_{self.name}.txt")

    async def complete(self) -> bool:
        await asyncio.sleep(0)
        return self.output().exists()

    async def run(self) -> None:
        await asyncio.sleep(0.01)
        self.output().write_text(f"async:{self.name}")


@dataclass(frozen=True)
class AsyncRequiresConsumer(Task):
    work_dir: str

    async def requires(self) -> dict[str, Task]:
        await asyncio.sleep(0)
        return {
            "left": AsyncLeafTask(name="L", work_dir=self.work_dir),
            "right": AsyncLeafTask(name="R", work_dir=self.work_dir),
        }

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/async_consumer.txt")

    async def run(self) -> None:
        inputs: dict[str, LocalTarget] = await self.ainput()
        left_val = inputs["left"].read_text()
        right_val = inputs["right"].read_text()
        self.output().write_text(f"{left_val}+{right_val}")


async def test_async_coroutine_run_requires_complete_and_ainput(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"async-coro-q-{uuid.uuid4().hex[:8]}"
    root = AsyncRequiresConsumer(work_dir=str(tmp_path))

    # Calling sync input() when requires() is async raises a clear TypeError
    with pytest.raises(TypeError, match="ainput"):
        root.input()

    async with create_worker(temporal_env.client, task_queue=queue):
        summary = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary.succeeded()
        assert len(summary.outcomes) == 3
        assert root.output().read_text() == "async:L+async:R"

        # Re-running prunes root via async complete() / Target.exists()
        summary2 = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary2.succeeded()
        assert summary2.counts()[TaskStatus.ALREADY_DONE] == 1
        assert summary2.counts()[TaskStatus.SUCCEEDED] == 0


# ---------------------------------------------------------------------------
# Async generator run() yielding dynamic tasks without holding a slot
# ---------------------------------------------------------------------------

_ASYNC_PLAN_CALLS: dict[str, int] = {}
_ASYNC_CLEANUP_CALLS: dict[str, int] = {}


@dataclass(frozen=True)
class AsyncDynamicOrchestrator(Task):
    run_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/async_dyn_{self.run_key}.txt")

    async def run(
        self,
    ) -> AsyncGenerator[Task | Sequence[Task], LocalTarget | list[LocalTarget]]:
        try:
            await asyncio.sleep(0)
            shards = self.get_last_checkpoint()
            if shards is None:
                _ASYNC_PLAN_CALLS[self.run_key] = (
                    _ASYNC_PLAN_CALLS.get(self.run_key, 0) + 1
                )
                shards = ["s1", "s2"]
                self.set_checkpoint(shards)

            # Wave 1: single dynamic dependency
            first_out = yield AsyncLeafTask(name="init", work_dir=self.work_dir)
            assert isinstance(first_out, LocalTarget)

            # Wave 2: batch dynamic dependencies
            batch_outs = yield [
                AsyncLeafTask(name=s, work_dir=self.work_dir) for s in shards
            ]
            assert isinstance(batch_outs, list)

            merged = "|".join(
                [first_out.read_text(), *(o.read_text() for o in batch_outs)]
            )
            self.output().write_text(merged)
        finally:
            await asyncio.sleep(0)
            _ASYNC_CLEANUP_CALLS[self.run_key] = (
                _ASYNC_CLEANUP_CALLS.get(self.run_key, 0) + 1
            )


async def test_async_generator_dynamic_yield_releases_slot_and_preserves_checkpoint(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"async-gen-q-{run_key}"
    root = AsyncDynamicOrchestrator(run_key=run_key, work_dir=str(tmp_path))

    # max_concurrent_activities=1 proves async generator releases its activity slot
    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=1,
    ):
        summary = await run_task(temporal_env.client, root, task_queue=queue)
        assert summary.succeeded()
        assert len(summary.outcomes) == 4
        assert root.output().read_text() == "async:init|async:s1|async:s2"
        # Checkpoint carried across all 3 waves, so planning ran only once
        assert _ASYNC_PLAN_CALLS[run_key] == 1
        # Async finally executed on wave 0 suspend, wave 1 suspend, and wave 2 finish
        assert _ASYNC_CLEANUP_CALLS[run_key] == 3


# ---------------------------------------------------------------------------
# Async Target (async exists / version_matches / record_version)
# ---------------------------------------------------------------------------

_ASYNC_STORE: dict[str, str] = {}
_ASYNC_VERSIONS: dict[str, str] = {}


@dataclass(frozen=True)
class AsyncMemoryTarget(Target):
    key: str

    async def exists(self) -> bool:
        await asyncio.sleep(0)
        return self.key in _ASYNC_STORE

    async def version_matches(self, expected_version: str) -> bool:
        await asyncio.sleep(0)
        return (
            self.key in _ASYNC_STORE
            and _ASYNC_VERSIONS.get(self.key) == expected_version
        )

    async def record_version(self, version: str) -> None:
        await asyncio.sleep(0)
        _ASYNC_VERSIONS[self.key] = version

    def write(self, value: str) -> None:
        _ASYNC_STORE[self.key] = value

    def read(self) -> str:
        return _ASYNC_STORE[self.key]


@dataclass(frozen=True)
class AsyncVersionedTask(Task):
    key: str
    payload: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(version="v1"))

    def output(self) -> AsyncMemoryTarget:
        return AsyncMemoryTarget(key=self.key)

    async def run(self) -> None:
        await asyncio.sleep(0)
        self.output().write(self.payload)


async def test_async_target_exists_and_versioning(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"async-target-q-{run_key}"
    store_key = f"mem-{run_key}"

    t1 = AsyncVersionedTask(
        key=store_key,
        payload="first",
        config=TaskConfig(version="v1"),
    )
    t2 = AsyncVersionedTask(
        key=store_key,
        payload="second",
        config=TaskConfig(version="v2"),
    )

    async with create_worker(temporal_env.client, task_queue=queue):
        s1 = await run_task(temporal_env.client, t1, task_queue=queue)
        assert s1.succeeded()
        assert s1.counts()[TaskStatus.SUCCEEDED] == 1
        assert _ASYNC_STORE[store_key] == "first"

        # Same version -> pruned as ALREADY_DONE via async version_matches()
        s2 = await run_task(temporal_env.client, t1, task_queue=queue)
        assert s2.succeeded()
        assert s2.counts()[TaskStatus.ALREADY_DONE] == 1
        assert _ASYNC_STORE[store_key] == "first"

        # Bumped version -> recomputed and async record_version() updates metadata
        s3 = await run_task(temporal_env.client, t2, task_queue=queue)
        assert s3.succeeded()
        assert s3.counts()[TaskStatus.SUCCEEDED] == 1
        assert _ASYNC_STORE[store_key] == "second"


# ---------------------------------------------------------------------------
# Async run() progress heartbeats on the event loop
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class AsyncProgressTask(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/async_progress.txt")

    async def run(self) -> None:
        self.set_status_message("Async step 1")
        self.set_progress_percentage(40.0)
        self.set_checkpoint({"step": 1})
        await asyncio.sleep(0)
        assert self.get_last_checkpoint() == {"step": 1}
        self.set_status_message("Async complete")
        self.set_progress_percentage(100.0)
        self.output().write_text("ok")


async def test_async_run_progress_heartbeats_on_event_loop(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    task = AsyncProgressTask(work_dir=str(tmp_path))
    activities = GooigiActivities(temporal_env.client)
    act_env = ActivityEnvironment()

    heartbeats: list[tuple[object, ...]] = []
    act_env.on_heartbeat = lambda *details: heartbeats.append(details)

    res = await act_env.run(activities.run, TaskSpec.from_task(task))
    assert res.done is True
    assert task.output().read_text() == "ok"

    payloads = [h[0] for h in heartbeats if h]
    assert any(
        isinstance(p, dict)
        and p.get("status_message") == "Async step 1"
        and p.get("progress_percentage") == 40.0
        for p in payloads
    )
    assert any(
        isinstance(p, dict)
        and p.get("status_message") == "Async complete"
        and p.get("progress_percentage") == 100.0
        and p.get("checkpoint") == {"step": 1}
        for p in payloads
    )
