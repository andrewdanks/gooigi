"""Production hardening tests: check retries, executor wiring, allowlist, dedup, schedules."""

from __future__ import annotations

from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import date, timedelta
from pathlib import Path
import threading
import uuid

import pytest
from temporalio.client import ScheduleOverlapPolicy, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    DAGRunInput,
    DAGWorkflow,
    LocalTarget,
    Task,
    TaskSpec,
    TaskStatus,
    create_worker,
    deterministic_workflow_id,
    extract_summary_from_error,
    run_task,
    schedule_task,
)

_ATTEMPTS: dict[str, int] = {}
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
        _ATTEMPTS[k] = _ATTEMPTS.get(k, 0) + 1
        if _ATTEMPTS[k] <= self.fail_complete_times:
            raise RuntimeError("transient complete error")
        return self.output().exists()

    def requires(self) -> list[Task]:
        k = f"{self.run_key}:requires"
        _ATTEMPTS[k] = _ATTEMPTS.get(k, 0) + 1
        if _ATTEMPTS[k] <= self.fail_requires_times:
            raise RuntimeError("transient requires error")
        return []

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/flaky_checks_{self.run_key}.txt")

    def run(self) -> None:
        k = f"{self.run_key}:run"
        _ATTEMPTS[k] = _ATTEMPTS.get(k, 0) + 1
        if self.fail_run_once and _ATTEMPTS[k] == 1:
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
        summary = await run_task(temporal_env.client, t_ok, task_queue=queue)
        assert summary.succeeded()
        assert _ATTEMPTS[f"{run_key}-ok:complete"] >= 2
        assert _ATTEMPTS[f"{run_key}-ok:requires"] == 2

        # 2. run() still defaults to max_attempts=1 and fails on first error
        t_fail = FlakyChecksTask(
            run_key=f"{run_key}-fail",
            work_dir=str(tmp_path),
            fail_run_once=True,
        )
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(temporal_env.client, t_fail, task_queue=queue)
        summary_fail = extract_summary_from_error(exc_info.value)
        assert summary_fail is not None
        assert _ATTEMPTS[f"{run_key}-fail:run"] == 1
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
            summary = await run_task(temporal_env.client, task, task_queue=queue)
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
            await run_task(temporal_env.client, task, task_queue=queue)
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
        summary_ok = await run_task(temporal_env.client, task, task_queue=queue)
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
            temporal_env.client, task, task_queue=queue, deduplicate=True
        )
        assert s1.succeeded()
        desc = await temporal_env.client.get_workflow_handle(expected_wf_id).describe()
        assert desc.id == expected_wf_id

        # Second call with deduplicate=True reuses the deterministic ID cleanly
        s2 = await run_task(
            temporal_env.client, task, task_queue=queue, deduplicate=True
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
            task_queue=queue,
            logical_date_param="run_date",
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
        import time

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
    import asyncio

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
