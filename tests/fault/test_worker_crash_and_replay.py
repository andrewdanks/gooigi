"""Worker crash, mid-flight restart, checkpoint recovery, and replay determinism tests."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
import threading
import time
import uuid

import pytest
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    Yields,
    create_worker,
    ensure_resource_manager,
    run_task,
    start_backfill_workflow,
)
from gooigi.backfill import BackfillWorkflow
from gooigi.resources import ResourceManagerWorkflow, ResourceState
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow

from ._helpers import replay_workflow_from_env

_CRASH_STATE: dict[str, dict[str, object]] = {}


@dataclass(frozen=True)
class _CheckpointCrashTask(Task):
    run_key: str
    out_file: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            max_attempts=3,
            heartbeat_timeout_seconds=2,
            retry_initial_interval_seconds=0.1,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        st = _CRASH_STATE[self.run_key]
        ckpt = self.get_last_checkpoint()
        if ckpt is None:
            prev_runs = st.get("phase1_runs", 0)
            st["phase1_runs"] = (prev_runs if isinstance(prev_runs, int) else 0) + 1
            self.set_checkpoint({"phase": 1, "token": "abc-123"})
            # Wait briefly so heartbeat flushes to Temporal server before worker crash
            time.sleep(0.35)
            started_ev = st["phase1_checkpointed"]
            assert isinstance(started_ev, threading.Event)
            started_ev.set()
            # Block until worker is torn down / cancelled
            deadline = time.monotonic() + 10.0
            while not self.is_cancelled() and time.monotonic() < deadline:
                time.sleep(0.05)
            raise RuntimeError("worker crashed mid-phase-1")

        st["resumed_checkpoint"] = ckpt
        self.output().write_json({"resumed_from": ckpt, "done": True})


@dataclass(frozen=True)
class _DynamicChildCrashable(Task):
    run_key: str
    name: str
    work_dir: str
    crash_first_attempt: bool = False
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            max_attempts=3,
            heartbeat_timeout_seconds=2,
            retry_initial_interval_seconds=0.1,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dyn_crash_{self.name}.txt")

    def run(self) -> None:
        ctx = self.execution_context()
        assert ctx is not None
        if self.crash_first_attempt and ctx.attempt == 1:
            st = _CRASH_STATE[self.run_key]
            ev = st["child_started"]
            assert isinstance(ev, threading.Event)
            ev.set()
            deadline = time.monotonic() + 10.0
            while not self.is_cancelled() and time.monotonic() < deadline:
                time.sleep(0.05)
            raise RuntimeError("child interrupted by worker crash")
        self.output().write_text(f"ok:{self.name}:attempt={ctx.attempt}")


@dataclass(frozen=True)
class _DynamicParentCrashable(Task):
    run_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dyn_parent_crash.txt")

    def run(self) -> Yields[list[LocalTarget]]:
        st = _CRASH_STATE[self.run_key]
        plan = self.get_last_checkpoint()
        if plan is None:
            prev_plans = st.get("plan_runs", 0)
            st["plan_runs"] = (prev_plans if isinstance(prev_plans, int) else 0) + 1
            plan = ["a", "b"]
            self.set_checkpoint(plan)
        outs = yield [
            _DynamicChildCrashable(
                run_key=self.run_key,
                name=n,
                work_dir=self.work_dir,
                crash_first_attempt=(n == "b"),
            )
            for n in plan
        ]
        self.output().write_text("|".join(o.read_text() for o in outs))


@dataclass(frozen=True)
class _ResourceCrashTask(Task):
    run_key: str
    out_file: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            resources={"db": 1},
            max_attempts=3,
            heartbeat_timeout_seconds=2,
            retry_initial_interval_seconds=0.1,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        ctx = self.execution_context()
        assert ctx is not None
        if ctx.attempt == 1:
            st = _CRASH_STATE[self.run_key]
            ev = st["holding_lease"]
            assert isinstance(ev, threading.Event)
            ev.set()
            deadline = time.monotonic() + 10.0
            while not self.is_cancelled() and time.monotonic() < deadline:
                time.sleep(0.05)
            raise RuntimeError("simulated worker crash while holding lease")
        self.output().write_text(f"recovered-attempt-{ctx.attempt}")


@dataclass(frozen=True)
class _ChaoticBranchTask(Task):
    label: str
    work_dir: str
    fail_once: bool = False
    always_fail: bool = False
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            resources={"db": 1},
            max_attempts=2,
            retry_initial_interval_seconds=0.05,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/chaos_{self.label}.txt")

    def run(self) -> None:
        ctx = self.execution_context()
        assert ctx is not None
        if self.always_fail:
            raise RuntimeError(f"permanent-failure:{self.label}")
        if self.fail_once and ctx.attempt == 1:
            raise RuntimeError(f"transient-failure:{self.label}")
        self.output().write_text(f"{self.label}:{ctx.attempt}")


@dataclass(frozen=True)
class _ChaoticRoot(Task):
    day: date
    work_dir: str
    fail_branch: bool = False

    def requires(self) -> list[Task]:
        return [
            _ChaoticBranchTask(
                label=f"{self.day.isoformat()}_retry",
                work_dir=self.work_dir,
                fail_once=True,
            ),
            _ChaoticBranchTask(
                label=f"{self.day.isoformat()}_maybe_fail",
                work_dir=self.work_dir,
                always_fail=self.fail_branch,
            ),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/chaos_root_{self.day.isoformat()}.txt")

    def run(self) -> Yields[LocalTarget]:
        dyn = yield _ChaoticBranchTask(
            label=f"{self.day.isoformat()}_dyn",
            work_dir=self.work_dir,
        )
        self.output().write_text(dyn.read_text())


@pytest.mark.fault
async def test_worker_crash_mid_activity_recovers_from_checkpoint(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Stopping Worker 1 mid-activity lets Worker 2 resume from the persisted checkpoint."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-crash-ckpt-{run_key}"
    wf_id = f"crash-ckpt-{run_key}"
    checkpointed = threading.Event()
    _CRASH_STATE[run_key] = {"phase1_checkpointed": checkpointed}

    out = tmp_path / "ckpt_recovered.json"
    task = _CheckpointCrashTask(run_key=run_key, out_file=str(out))

    worker1 = create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
        graceful_shutdown_timeout=timedelta(milliseconds=100),
    )
    async with worker1:
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(root=TaskSpec.from_task(task)),
            id=wf_id,
            task_queue=queue,
        )
        assert await asyncio.to_thread(checkpointed.wait, 10.0)
        # Wait until Temporal server has actually persisted the checkpoint heartbeat
        # before tearing down worker1 (avoids Temporal SDK heartbeat throttle races).
        persisted = False
        for _ in range(100):
            desc = await handle.describe()
            for pa in desc.raw_description.pending_activities:
                if pa.HasField("heartbeat_details") and pa.heartbeat_details.payloads:
                    decoded = await temporal_env.client.data_converter.decode(
                        list(pa.heartbeat_details.payloads)
                    )
                    if (
                        decoded
                        and isinstance(decoded[0], dict)
                        and decoded[0].get("checkpoint")
                        == {"phase": 1, "token": "abc-123"}
                    ):
                        persisted = True
                        break
            if persisted:
                break
            await asyncio.sleep(0.1)
        assert persisted, "Checkpoint heartbeat was not persisted before worker crash"
        # Exit worker1 context -> forces rapid shutdown mid-activity

    # Spin up replacement Worker 2 on the same queue
    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        summary = await asyncio.wait_for(handle.result(), timeout=20.0)

    assert summary.succeeded(), summary.format()
    assert _CRASH_STATE[run_key]["phase1_runs"] == 1
    assert _CRASH_STATE[run_key]["resumed_checkpoint"] == {
        "phase": 1,
        "token": "abc-123",
    }
    assert out.exists()

    # Verify the crashed+recovered history replays cleanly
    events = await replay_workflow_from_env(temporal_env.client, wf_id, [DAGWorkflow])
    assert events > 0


@pytest.mark.fault
async def test_worker_crash_mid_dynamic_yield_preserves_progress_and_completes(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Worker crash while a dynamically yielded child runs must recover without re-planning."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-crash-dyn-{run_key}"
    wf_id = f"crash-dyn-{run_key}"
    child_started = threading.Event()
    _CRASH_STATE[run_key] = {"child_started": child_started}

    parent = _DynamicParentCrashable(run_key=run_key, work_dir=str(tmp_path))

    worker1 = create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
        graceful_shutdown_timeout=timedelta(milliseconds=100),
    )
    async with worker1:
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(root=TaskSpec.from_task(parent)),
            id=wf_id,
            task_queue=queue,
        )
        assert await asyncio.to_thread(child_started.wait, 10.0)

    # Replacement worker finishes the dynamic child and resumes the parent wave
    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        summary = await asyncio.wait_for(handle.result(), timeout=20.0)

    assert summary.succeeded(), summary.format()
    assert _CRASH_STATE[run_key]["plan_runs"] == 1
    assert parent.output().read_text() == "ok:a:attempt=1|ok:b:attempt=2"

    await replay_workflow_from_env(temporal_env.client, wf_id, [DAGWorkflow])


@pytest.mark.fault
async def test_worker_crash_while_holding_resource_lease_recovers_cleanly(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Worker crash mid-activity while holding a resource lease must recover and release cleanly."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-crash-res-{run_key}"
    rm_id = f"rm-crash-res-{run_key}"
    wf_id = f"crash-res-{run_key}"
    holding = threading.Event()
    _CRASH_STATE[run_key] = {"holding_lease": holding}

    out = tmp_path / "res_recovered.txt"
    task = _ResourceCrashTask(run_key=run_key, out_file=str(out))

    worker1 = create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
        graceful_shutdown_timeout=timedelta(milliseconds=100),
    )
    async with worker1:
        await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=30.0,
        )
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=TaskSpec.from_task(task),
                resource_manager_id=rm_id,
                lease_renew_interval_seconds=1.0,
            ),
            id=wf_id,
            task_queue=queue,
        )
        assert await asyncio.to_thread(holding.wait, 10.0)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        summary = await asyncio.wait_for(handle.result(), timeout=20.0)
        rm = temporal_env.client.get_workflow_handle(rm_id)
        state: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)

    assert summary.succeeded(), summary.format()
    assert out.read_text() == "recovered-attempt-2"
    assert state.leases == {}

    await replay_workflow_from_env(temporal_env.client, wf_id, [DAGWorkflow])
    await replay_workflow_from_env(
        temporal_env.client, rm_id, [ResourceManagerWorkflow]
    )


@pytest.mark.fault
async def test_replay_determinism_on_chaotic_fault_histories(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Replay DAGWorkflow, ResourceManagerWorkflow, and BackfillWorkflow from real fault histories."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-replay-{run_key}"
    rm_id = f"rm-replay-{run_key}"
    bf_id = f"bf-replay-{run_key}"
    dag_ok_id = f"dag-replay-ok-{run_key}"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2},
            workflow_id=rm_id,
            task_queue=queue,
            continue_as_new_threshold=50,
        )
        # Standalone DAG with retry + dynamic yield + resource lease
        s = await run_task(
            temporal_env.client,
            _ChaoticRoot(day=date(2026, 7, 1), work_dir=str(tmp_path)),
            workflow_id=dag_ok_id,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )
        assert s.succeeded()

        # Backfill with one succeeding and one failing partition
        bf_tasks = [
            _ChaoticRoot(
                day=date(2026, 7, 2), work_dir=str(tmp_path), fail_branch=False
            ),
            _ChaoticRoot(
                day=date(2026, 7, 3), work_dir=str(tmp_path), fail_branch=True
            ),
        ]
        bf_handle = await start_backfill_workflow(
            temporal_env.client,
            bf_tasks,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
            max_concurrency=2,
            workflow_id=bf_id,
        )
        bf_status = await asyncio.wait_for(bf_handle.result(), timeout=30.0)
        assert bf_status.succeeded == 1
        assert bf_status.failed == 1

    await replay_workflow_from_env(temporal_env.client, dag_ok_id, [DAGWorkflow])
    await replay_workflow_from_env(temporal_env.client, bf_id, [BackfillWorkflow])
    await replay_workflow_from_env(
        temporal_env.client, rm_id, [ResourceManagerWorkflow]
    )
