"""Tests for ResourceManagerWorkflow (Entity Workflow + Continue-As-New)."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
import threading
import time
import uuid

import pytest
from temporalio.client import (
    WorkflowExecutionStatus,
    WorkflowFailureError,
    WorkflowUpdateFailedError,
)
from temporalio.testing import WorkflowEnvironment

from gooigi import (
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
from gooigi.resources import (
    _MAX_CURRENT_DETAILS_LEASES,
    _MAX_CURRENT_DETAILS_WAITERS,
    ResourceManagerWorkflow,
    ResourceState,
)
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow

_LOCK = threading.Lock()
_ACTIVE_DB: dict[str, int] = {}
_MAX_DB: dict[str, int] = {}


def _enter_db(run_key: str, units: int) -> None:
    with _LOCK:
        current = _ACTIVE_DB.get(run_key, 0) + units
        _ACTIVE_DB[run_key] = current
        _MAX_DB[run_key] = max(_MAX_DB.get(run_key, 0), current)


def _exit_db(run_key: str, units: int) -> None:
    with _LOCK:
        _ACTIVE_DB[run_key] = _ACTIVE_DB.get(run_key, 0) - units


@dataclass(frozen=True)
class DbTask(Task):
    slot_id: int
    work_dir: str
    run_key: str
    fail: bool = False
    sleep_seconds: float = 0.15
    config: TaskConfig = field(default_factory=lambda: TaskConfig(resources={"db": 1}))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/db_{self.slot_id}.txt")

    def run(self) -> None:
        units = self.config.resources.get("db", 1)
        _enter_db(self.run_key, units)
        try:
            time.sleep(self.sleep_seconds)
            if self.fail:
                raise RuntimeError(f"db task {self.slot_id} failed")
            self.output().write_text(f"slot-{self.slot_id}")
        finally:
            _exit_db(self.run_key, units)


@dataclass(frozen=True)
class ParallelDbRoot(Task):
    work_dir: str
    run_key: str
    count: int = 3
    fail_slot: int = -1

    def requires(self) -> list[Task]:
        return [
            DbTask(
                slot_id=i,
                work_dir=self.work_dir,
                run_key=self.run_key,
                fail=(i == self.fail_slot),
            )
            for i in range(self.count)
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/parallel_root.txt")

    def run(self) -> None:
        self.output().write_text("all-db-done")


async def test_resource_capacity_enforced_across_parallel_tasks(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"res-cap-q-{run_key}"
    rm_id = f"rm-{run_key}"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        rm_handle = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2},
            workflow_id=rm_id,
            task_queue=queue,
        )

        # 4 parallel tasks each requiring db=1 against capacity db=2
        root = ParallelDbRoot(work_dir=str(tmp_path), run_key=run_key, count=4)
        summary = await run_task(
            temporal_env.client,
            root,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )

        assert summary.succeeded()
        assert _MAX_DB[run_key] <= 2
        assert _MAX_DB[run_key] >= 1
        assert _ACTIVE_DB[run_key] == 0

        # Confirm all leases were released
        state: ResourceState = await rm_handle.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}


async def test_resource_released_when_task_raises_exception(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"res-fail-q-{run_key}"
    rm_id = f"rm-fail-{run_key}"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        rm_handle = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2},
            workflow_id=rm_id,
            task_queue=queue,
        )

        # Slot 0 fails, slots 1 & 2 succeed; capacity must never exceed 2 and
        # slot 0's lease must be freed in the finally block!
        root = ParallelDbRoot(
            work_dir=str(tmp_path), run_key=run_key, count=3, fail_slot=0
        )
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client,
                root,
                options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None

        assert summary.has_failures()
        assert _MAX_DB[run_key] <= 2

        failing_task = DbTask(
            slot_id=0, work_dir=str(tmp_path), run_key=run_key, fail=True
        )
        assert (
            summary.outcomes[TaskSpec.from_task(failing_task).task_id()].status
            == TaskStatus.FAILED
        )
        assert (
            summary.outcomes[TaskSpec.from_task(root).task_id()].status
            == TaskStatus.UPSTREAM_FAILED
        )

        # All leases must be released even after failure
        state: ResourceState = await rm_handle.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}

        # A follow-up task requiring the full capacity db=2 must acquire cleanly
        followup = DbTask(
            slot_id=99,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=0.02,
            config=TaskConfig(resources={"db": 2}),
        )
        summary2 = await run_task(
            temporal_env.client,
            followup,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )
        assert summary2.succeeded()


async def test_resource_manager_idempotency_validation_and_continue_as_new(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"res-can-q-{run_key}"
    rm_id = f"rm-can-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        rm_handle = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2, "gpu": 1},
            workflow_id=rm_id,
            task_queue=queue,
            continue_as_new_threshold=4,
        )
        initial_run_id = (await rm_handle.describe()).run_id

        # Request exceeding capacity is rejected by validator
        with pytest.raises(WorkflowUpdateFailedError):
            await rm_handle.execute_update("try_acquire", args=["bad-lease", {"db": 5}])

        # try_acquire is idempotent on lease_id (calling twice does not double-charge)
        res1 = await rm_handle.execute_update(
            "try_acquire", args=["lease-1", {"db": 2}]
        )
        res2 = await rm_handle.execute_update(
            "try_acquire", args=["lease-1", {"db": 2}]
        )
        assert res1["acquired"] is True
        assert res2["acquired"] is True
        state: ResourceState = await rm_handle.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {"lease-1": {"db": 2}}

        # Trigger enough ops (try_acquire/release) to cross continue_as_new_threshold=4
        # while keeping lease-1 held across Continue-As-New!
        res_gpu = await rm_handle.execute_update(
            "try_acquire", args=["lease-gpu", {"gpu": 1}]
        )
        assert res_gpu["acquired"] is True
        await rm_handle.signal("release", "lease-gpu")

        # Wait for Continue-As-New to rotate to a new run_id
        new_run_id = initial_run_id
        for _ in range(200):
            desc = await rm_handle.describe()
            if desc.run_id != initial_run_id:
                new_run_id = desc.run_id
                break
            await asyncio.sleep(0.05)

        assert new_run_id != initial_run_id

        # Active lease-1 must be preserved across Continue-As-New!
        new_handle = temporal_env.client.get_workflow_handle(rm_id)
        post_can_state: ResourceState = await new_handle.query(
            ResourceManagerWorkflow.get_state
        )
        assert post_can_state.leases == {"lease-1": {"db": 2}}

        await new_handle.signal("release", "lease-1")
        final_state: ResourceState = await new_handle.query(
            ResourceManagerWorkflow.get_state
        )
        assert final_state.leases == {}


async def test_resource_manager_fifo_fairness_and_sync_capacity(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-fifo-q-{run_key}"
    rm_id = f"rm-fifo-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"gpu": 4},
            workflow_id=rm_id,
            task_queue=queue,
        )

        res_holder = await rm.execute_update("try_acquire", args=["holder", {"gpu": 2}])
        assert res_holder["acquired"] is True

        res_large = await rm.execute_update("try_acquire", args=["large-4", {"gpu": 4}])
        assert res_large["status"] == "queued"

        res_small = await rm.execute_update("try_acquire", args=["small-1", {"gpu": 1}])
        assert res_small["status"] == "queued"

        # small-1 must stay queued behind large-4 even though 2 GPUs are free!
        assert (await rm.query("check_lease", args=["small-1"]))["status"] == "queued"

        await rm.signal("release", "holder")
        # large-4 is promoted immediately; small-1 remains queued behind large-4.
        assert (await rm.query("check_lease", args=["large-4"]))["acquired"] is True
        assert (await rm.query("check_lease", args=["small-1"]))["status"] == "queued"

        await rm.signal("release", "large-4")
        assert (await rm.query("check_lease", args=["small-1"]))["acquired"] is True
        await rm.signal("release", "small-1")

        await ensure_resource_manager(
            temporal_env.client,
            capacity={"gpu": 8, "db": 2},
            workflow_id=rm_id,
            task_queue=queue,
            sync_capacity=True,
        )
        updated: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
        assert updated.capacity == {"gpu": 8, "db": 2}


async def test_resource_manager_lease_ttl_expiry_and_renew(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-ttl-q-{run_key}"
    rm_id = f"rm-ttl-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=0.8,
        )

        res = await rm.execute_update("try_acquire", args=["orphan", {"db": 1}])
        assert res["acquired"] is True
        assert await rm.execute_update("renew_lease", args=["orphan"]) is True

        succ = await rm.execute_update("try_acquire", args=["successor", {"db": 1}])
        assert succ["status"] == "queued"

        acquired = False
        for _ in range(200):
            chk = await rm.query("check_lease", args=["successor"])
            if chk["acquired"]:
                acquired = True
                break
            await asyncio.sleep(0.05)
        assert acquired is True
        state: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
        assert "orphan" not in state.leases
        assert state.leases == {"successor": {"db": 1}}
        await rm.signal("release", "successor")


async def test_dag_workflow_auto_renews_resource_lease_past_ttl(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-autorenew-q-{run_key}"
    rm_id = f"rm-autorenew-{run_key}"

    async with create_worker(
        temporal_env.client, task_queue=queue, heartbeat_interval_seconds=0.2
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=2.5,
        )
        # Task sleeps 3.2s (> 2.5s TTL), while DAGWorkflow renews every 0.5s.
        # A competing task running concurrently must NOT overlap.
        t1 = DbTask(
            slot_id=1,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=3.2,
            config=TaskConfig(resources={"db": 1}),
        )
        t2 = DbTask(
            slot_id=2,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=0.1,
            config=TaskConfig(resources={"db": 1}),
        )
        s1, s2 = await asyncio.gather(
            run_task(
                temporal_env.client,
                t1,
                options=RunOptions(
                    task_queue=queue,
                    resource_manager_id=rm_id,
                    lease_renew_interval_seconds=0.5,
                ),
            ),
            run_task(
                temporal_env.client,
                t2,
                options=RunOptions(
                    task_queue=queue,
                    resource_manager_id=rm_id,
                    lease_renew_interval_seconds=0.5,
                ),
            ),
        )
        assert s1.succeeded()
        assert s2.succeeded()
        assert _MAX_DB[run_key] == 1
        state: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}


async def test_lease_fencing_cancels_running_task_when_lease_lost(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-fence-q-{run_key}"
    rm_id = f"rm-fence-{run_key}"

    async with create_worker(
        temporal_env.client, task_queue=queue, heartbeat_interval_seconds=0.2
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=60.0,
        )
        long_task = DbTask(
            slot_id=1,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=8.0,
            config=TaskConfig(resources={"db": 1}, heartbeat_timeout_seconds=2),
        )
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=TaskSpec.from_task(long_task),
                resource_manager_id=rm_id,
                lease_renew_interval_seconds=0.3,
            ),
            id=f"gooigi-fence-{run_key}",
            task_queue=queue,
        )

        # Wait for the task to acquire its lease, then forcibly revoke it on the RM.
        active_lease_id: str | None = None
        for _ in range(200):
            st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
            if st.leases:
                active_lease_id = next(iter(st.leases))
                break
            await asyncio.sleep(0.05)
        assert active_lease_id is not None

        await rm.signal("release", active_lease_id)

        # On the next renewal tick, DAGWorkflow detects lease loss and fails the task.
        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(handle.result(), timeout=20.0)
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        outcome = summary.outcomes[TaskSpec.from_task(long_task).task_id()]
        assert outcome.status == TaskStatus.FAILED
        assert outcome.error is not None
        assert "ResourceLeaseLost" in outcome.error


async def test_task_declaring_resources_without_resource_manager_fails_clearly(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-missing-cfg-q-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        task = DbTask(
            slot_id=1,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=0.01,
            config=TaskConfig(resources={"db": 1}),
        )
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client,
                task,
                options=RunOptions(task_queue=queue, resource_manager_id=None),
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        outcome = summary.outcomes[TaskSpec.from_task(task).task_id()]
        assert outcome.status == TaskStatus.FAILED
        assert outcome.error is not None
        assert "no resource_manager_id is configured" in outcome.error


async def test_missing_resource_manager_workflow_fails_fast(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-notfound-q-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        task = DbTask(
            slot_id=1,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=0.01,
            config=TaskConfig(resources={"db": 1}),
        )
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client,
                task,
                options=RunOptions(
                    task_queue=queue, resource_manager_id=f"rm-does-not-exist-{run_key}"
                ),
            )
        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        outcome = summary.outcomes[TaskSpec.from_task(task).task_id()]
        assert outcome.status == TaskStatus.FAILED
        assert outcome.error is not None
        assert "ResourceManagerNotFound" in outcome.error


async def test_set_capacity_fails_impossible_waiters_including_zero(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-shrink-q-{run_key}"
    rm_id = f"rm-shrink-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"gpu": 2},
            workflow_id=rm_id,
            task_queue=queue,
        )
        res_holder = await rm.execute_update("try_acquire", args=["holder", {"gpu": 2}])
        assert res_holder["acquired"] is True

        assert (await rm.execute_update("try_acquire", args=["waiter-2", {"gpu": 2}]))[
            "status"
        ] == "queued"
        assert (await rm.execute_update("try_acquire", args=["waiter-1", {"gpu": 1}]))[
            "status"
        ] == "queued"

        # Reduce gpu capacity from 2 -> 1: waiter-2 can never fit and fails immediately.
        await rm.signal("set_capacity", {"gpu": 1})
        chk_2 = await rm.query("check_lease", args=["waiter-2"])
        assert chk_2["status"] == "failed"
        assert chk_2["error_type"] == "CapacityReducedError"
        assert (await rm.query("check_lease", args=["waiter-1"]))["status"] == "queued"

        # Reduce gpu capacity to 0: waiter-1 can never fit either and fails immediately.
        await rm.signal("set_capacity", {"gpu": 0})
        chk_1 = await rm.query("check_lease", args=["waiter-1"])
        assert chk_1["status"] == "failed"
        assert chk_1["error_type"] == "CapacityReducedError"

        await rm.signal("release", "holder")


async def test_dag_workflow_cancellation_propagates_and_releases_lease(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-cancel-q-{run_key}"
    rm_id = f"rm-cancel-{run_key}"

    async with create_worker(
        temporal_env.client, task_queue=queue, heartbeat_interval_seconds=0.2
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
        )
        long_task = DbTask(
            slot_id=1,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=10.0,
            config=TaskConfig(resources={"db": 1}, heartbeat_timeout_seconds=2),
        )
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=TaskSpec.from_task(long_task),
                resource_manager_id=rm_id,
            ),
            id=f"gooigi-cancel-{run_key}",
            task_queue=queue,
        )

        # Wait until the lease is acquired in ResourceManagerWorkflow
        for _ in range(200):
            st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
            if st.leases:
                break
            await asyncio.sleep(0.05)
        assert st.leases

        await handle.cancel()
        with pytest.raises(WorkflowFailureError):
            await handle.result()

        desc = await handle.describe()
        assert desc.status == WorkflowExecutionStatus.CANCELED

        # Lease must be released immediately via shielded finally block
        for _ in range(200):
            final_state: ResourceState = await rm.query(
                ResourceManagerWorkflow.get_state
            )
            if not final_state.leases:
                break
            await asyncio.sleep(0.05)
        assert final_state.leases == {}


_WAIT_CANCEL_GATES: dict[str, threading.Event] = {}


@dataclass(frozen=True)
class ShortResourceTask(Task):
    out_path: str
    hold_seconds: float = 0.05
    gate_key: str | None = None
    config = TaskConfig(resources={"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_path)

    def run(self) -> None:
        if self.gate_key is not None:
            _WAIT_CANCEL_GATES[self.gate_key].wait(timeout=15.0)
        else:
            time.sleep(self.hold_seconds)
        self.output().write_text("ok")


async def test_cancel_while_waiting_for_lease_does_not_leak_lease(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"wait-cancel-q-{run_key}"
    rm_id = f"rm-wait-cancel-{run_key}"
    gate_key = f"wait-cancel-gate-{run_key}"
    release = threading.Event()
    _WAIT_CANCEL_GATES[gate_key] = release

    async with create_worker(temporal_env.client, task_queue=queue):
        try:
            rm = await ensure_resource_manager(
                temporal_env.client,
                capacity={"db": 1},
                workflow_id=rm_id,
                task_queue=queue,
            )
            holder_task = ShortResourceTask(
                out_path=str(tmp_path / "holder.txt"), gate_key=gate_key
            )
            waiter_task = ShortResourceTask(
                out_path=str(tmp_path / "waiter.txt"), hold_seconds=0.1
            )
            holder = asyncio.create_task(
                run_task(
                    temporal_env.client,
                    holder_task,
                    workflow_id=f"holder-{run_key}",
                    options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                )
            )
            for _ in range(200):
                st = await rm.query(ResourceManagerWorkflow.get_state)
                if st.leases:
                    break
                await asyncio.sleep(0.05)
            assert len(st.leases) == 1

            waiter = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(waiter_task),
                    resource_manager_id=rm_id,
                ),
                id=f"waiter-{run_key}",
                task_queue=queue,
            )
            for _ in range(200):
                st = await rm.query(ResourceManagerWorkflow.get_state)
                if st.waiters:
                    break
                await asyncio.sleep(0.05)
            assert len(st.waiters) == 1

            await waiter.cancel()
            with pytest.raises(WorkflowFailureError):
                await waiter.result()

            release.set()
            await holder
            # Give ResourceManagerWorkflow a moment to process any trailing updates/signals
            for _ in range(100):
                final_state = await rm.query(ResourceManagerWorkflow.get_state)
                if not final_state.leases and not final_state.waiters:
                    break
                await asyncio.sleep(0.05)
            assert final_state.leases == {}
            assert final_state.waiters == {}
            assert not (tmp_path / "waiter.txt").exists()
        finally:
            release.set()


async def test_reused_workflow_id_uses_distinct_run_scoped_lease_id(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"reuse-wfid-q-{run_key}"
    rm_id = f"rm-reuse-{run_key}"
    fixed_wf_id = f"gooigi-fixed-{run_key}"

    async with create_worker(
        temporal_env.client, task_queue=queue, heartbeat_interval_seconds=0.2
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
        )
        # First run acquires a lease and completes
        task1 = ShortResourceTask(
            out_path=str(tmp_path / "first.txt"), hold_seconds=0.05
        )
        s1 = await run_task(
            temporal_env.client,
            task1,
            workflow_id=fixed_wf_id,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )
        assert s1.succeeded()

        # Delete output and re-run with the exact same workflow_id; run_id scoping
        # guarantees a fresh lease_id that never collides with prior run signals.
        (tmp_path / "first.txt").unlink()
        s2 = await run_task(
            temporal_env.client,
            task1,
            workflow_id=fixed_wf_id,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )
        assert s2.succeeded()
        state = await rm.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}


async def test_resource_manager_preserves_fifo_waiter_order_across_continue_as_new(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"rm-fifo-can-q-{run_key}"
    rm_id = f"rm-fifo-can-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"gpu": 4, "aux": 1},
            workflow_id=rm_id,
            task_queue=queue,
            continue_as_new_threshold=5,
        )
        initial_run_id = (await rm.describe()).run_id

        # Hold 2 GPUs so a 4-GPU waiter must block, and a subsequent 1-GPU waiter
        # must queue behind it in FIFO order.
        assert (await rm.execute_update("try_acquire", args=["holder", {"gpu": 2}]))[
            "acquired"
        ] is True
        assert (await rm.execute_update("try_acquire", args=["large-4", {"gpu": 4}]))[
            "status"
        ] == "queued"
        assert (await rm.execute_update("try_acquire", args=["small-1", {"gpu": 1}]))[
            "status"
        ] == "queued"

        # Trigger Continue-As-New via unrelated aux ops while waiters are queued.
        for i in range(3):
            res_aux = await rm.execute_update(
                "try_acquire", args=[f"aux-{i}", {"aux": 1}]
            )
            assert res_aux["acquired"] is True
            await rm.signal("release", f"aux-{i}")

        rotated = False
        for _ in range(200):
            desc = await rm.describe()
            if desc.run_id != initial_run_id:
                rotated = True
                break
            await asyncio.sleep(0.05)
        assert rotated

        # After Continue-As-New, release holder and verify large-4 STILL wins before small-1.
        fresh_rm = temporal_env.client.get_workflow_handle(rm_id)
        await fresh_rm.signal("release", "holder")
        assert (await fresh_rm.query("check_lease", args=["large-4"]))[
            "acquired"
        ] is True
        assert (await fresh_rm.query("check_lease", args=["small-1"]))[
            "status"
        ] == "queued"

        await fresh_rm.signal("release", "large-4")
        assert (await fresh_rm.query("check_lease", args=["small-1"]))[
            "acquired"
        ] is True
        await fresh_rm.signal("release", "small-1")


@dataclass(frozen=True)
class ShortTtlResourceTask(Task):
    work_dir: str
    sleep_seconds: float = 1.4
    config = TaskConfig(resources={"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/short_ttl.txt")

    def run(self) -> None:
        time.sleep(self.sleep_seconds)
        self.output().write_text("ok")


async def test_lease_renewal_auto_clamps_to_shorter_resource_manager_ttl(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ttl-clamp-q-{run_key}"
    rm_id = f"rm-ttl-clamp-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=3.0,
        )
        task = ShortTtlResourceTask(work_dir=str(tmp_path), sleep_seconds=4.0)
        summary = await run_task(
            temporal_env.client,
            task,
            options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
        )
        assert summary.succeeded()
        assert task.output().read_text() == "ok"


def test_resource_manager_current_details_caps_leases_and_waiters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    captured: list[str] = []
    monkeypatch.setattr(
        "gooigi.resources.workflow.set_current_details",
        lambda text: captured.append(text),
    )

    leases = {
        f"wf-{i:04d}:task:abc": {"db": 1}
        for i in range(_MAX_CURRENT_DETAILS_LEASES + 25)
    }
    rm = ResourceManagerWorkflow(ResourceState(capacity={"db": 200}, leases=leases))
    for i in range(_MAX_CURRENT_DETAILS_WAITERS + 15):
        lid = f"wait-{i:04d}:task:def"
        rm._waiter_queue.append(lid)
        rm._waiters[lid] = {"db": 1}

    rm._update_current_details()
    assert len(captured) == 1
    md = captured[0]
    assert "…and 25 more active leases" in md
    assert "…and 15 more queued waiters" in md
