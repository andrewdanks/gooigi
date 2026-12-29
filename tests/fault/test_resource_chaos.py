"""Fault & contention tests for ResourceManagerWorkflow and DAG resource leases."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
import threading
import time
from typing import Any
from unittest.mock import patch
import uuid

import pytest
from temporalio.client import WorkflowExecutionStatus, WorkflowFailureError
from temporalio.service import RPCError, RPCStatusCode
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    TaskStatus,
    create_worker,
    ensure_resource_manager,
    run_task,
)
from gooigi.resources import ResourceManagerWorkflow, ResourceState
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow

from ._helpers import ConcurrencyTracker, replay_workflow_from_env

_TRACKER = ConcurrencyTracker()
_HOLD_EVENTS: dict[str, tuple[threading.Event, threading.Event]] = {}


@dataclass(frozen=True)
class _ContendingDbTask(Task):
    slot_id: int
    work_dir: str
    run_key: str
    sleep_seconds: float = 0.08
    config: TaskConfig = field(default_factory=lambda: TaskConfig(resources={"db": 1}))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/db_{self.slot_id}.txt")

    def run(self) -> None:
        units = self.config.resources.get("db", 1)
        _TRACKER.enter(self.run_key, units)
        try:
            time.sleep(self.sleep_seconds)
            self.output().write_text(f"slot-{self.slot_id}")
        finally:
            _TRACKER.exit(self.run_key, units)


@dataclass(frozen=True)
class _FanoutContentionRoot(Task):
    work_dir: str
    run_key: str
    count: int
    sleep_seconds: float = 0.06

    def requires(self) -> list[Task]:
        return [
            _ContendingDbTask(
                slot_id=i,
                work_dir=self.work_dir,
                run_key=self.run_key,
                sleep_seconds=self.sleep_seconds,
            )
            for i in range(self.count)
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/fanout_root.txt")

    def run(self) -> None:
        self.output().write_text("done")


@dataclass(frozen=True)
class _GatedDbTask(Task):
    gate_key: str
    work_dir: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            resources={"db": 1}, heartbeat_timeout_seconds=3
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gated_{self.gate_key}.txt")

    def run(self) -> None:
        started, release = _HOLD_EVENTS[self.gate_key]
        started.set()
        deadline = time.monotonic() + 30.0
        while not release.is_set() and time.monotonic() < deadline:
            if self.is_cancelled():
                return
            time.sleep(0.05)
        self.output().write_text("released")


@pytest.mark.fault
@pytest.mark.scale
async def test_high_contention_exceeding_max_inflight_updates(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """25 concurrent tasks contending on db=2 exceeds Temporal's default 10 in-flight updates.

    Production invariant: all 25 tasks must acquire, run, and succeed without
    hitting non-retryable update rejections or leaking leases, and peak concurrency
    must never exceed capacity=2.
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-25-{run_key}"
    rm_id = f"rm-25-{run_key}"
    _TRACKER.reset(run_key)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=32,
        heartbeat_interval_seconds=0.25,
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2},
            workflow_id=rm_id,
            task_queue=queue,
            continue_as_new_threshold=200,
        )
        root = _FanoutContentionRoot(
            work_dir=str(tmp_path), run_key=run_key, count=25, sleep_seconds=0.1
        )
        summary = await asyncio.wait_for(
            run_task(
                temporal_env.client,
                root,
                options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
            ),
            timeout=60.0,
        )

        assert summary.succeeded(), summary.format()
        assert _TRACKER.total_entries[run_key] == 25
        assert _TRACKER.peak[run_key] <= 2
        assert _TRACKER.active[run_key] == 0

        state: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}
        assert state.waiters == {}


@pytest.mark.fault
@pytest.mark.scale
async def test_lease_renewal_succeeds_while_12_waiters_are_blocked_on_pool(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """When 12 tasks are blocked waiting for db=1, the active holder's renew_lease update
    and unrelated resource pools MUST succeed promptly without hitting Temporal's
    10 in-flight update cap!
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-renew-starve-{run_key}"
    rm_id = f"rm-renew-starve-{run_key}"
    gate_key = f"starve-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _HOLD_EVENTS[gate_key] = (started, release)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=64,
        heartbeat_interval_seconds=0.2,
    ):
        try:
            rm = await ensure_resource_manager(
                temporal_env.client,
                capacity={"db": 1, "aux": 1},
                workflow_id=rm_id,
                task_queue=queue,
                continue_as_new_threshold=500,
                lease_ttl_seconds=60.0,
            )
            holder = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(
                        _GatedDbTask(gate_key=gate_key, work_dir=str(tmp_path))
                    ),
                    resource_manager_id=rm_id,
                    lease_renew_interval_seconds=0.4,
                ),
                id=f"starve-holder-{run_key}",
                task_queue=queue,
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            # Queue 12 real DAGWorkflow waiters on db=1 (> Temporal's 10 in-flight update cap)
            waiter_handles = []
            for i in range(12):
                wt = _ContendingDbTask(
                    slot_id=i,
                    work_dir=str(tmp_path),
                    run_key=run_key,
                    sleep_seconds=0.02,
                )
                h = await temporal_env.client.start_workflow(
                    DAGWorkflow.run,
                    DAGRunInput(
                        root=TaskSpec.from_task(wt),
                        resource_manager_id=rm_id,
                    ),
                    id=f"starve-waiter-{run_key}-{i}",
                    task_queue=queue,
                )
                waiter_handles.append(h)

            # Wait until all 12 waiters are queued in ResourceManagerWorkflow
            for _ in range(300):
                st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
                if len(st.waiters) == 12:
                    break
                await asyncio.sleep(0.05)
            assert len(st.waiters) == 12, (
                f"Expected all 12 waiters queued, got {len(st.waiters)}"
            )

            # 1. Active holder's lease renewal MUST succeed promptly
            holder_lease = next(iter(st.leases))
            renewed = await asyncio.wait_for(
                rm.execute_update("renew_lease", args=[holder_lease]),
                timeout=10.0,
            )
            assert renewed is True

            # 2. An unrelated pool ("aux") on the same RM must NOT be deadlocked
            aux_task = _ContendingDbTask(
                slot_id=99,
                work_dir=str(tmp_path),
                run_key=f"{run_key}-aux",
                sleep_seconds=0.02,
                config=TaskConfig(resources={"aux": 1}),
            )
            aux_summary = await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    aux_task,
                    options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                ),
                timeout=15.0,
            )
            assert aux_summary.succeeded()

            # Release holder and verify all 12 waiters complete cleanly
            release.set()
            assert (await asyncio.wait_for(holder.result(), timeout=15.0)).succeeded()
            for h in waiter_handles:
                res = await asyncio.wait_for(h.result(), timeout=30.0)
                assert res.succeeded(), res.format()

            final_st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
            assert final_st.leases == {}
            assert final_st.waiters == {}
        finally:
            release.set()


@pytest.mark.fault
@pytest.mark.scale
async def test_resource_contention_across_rapid_continue_as_new_rotations(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """16 concurrent DAG runs contending across frequent Continue-As-New rotations.

    Production invariant: rapid CAN rotation under active waiters must never
    drop waiters, fail tasks, exceed capacity, or leak leases.
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-can-{run_key}"
    rm_id = f"rm-can-{run_key}"
    _TRACKER.reset(run_key)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=24,
        heartbeat_interval_seconds=0.2,
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2},
            workflow_id=rm_id,
            task_queue=queue,
            continue_as_new_threshold=8,
            lease_ttl_seconds=60.0,
        )
        initial_run_id = (await rm.describe()).run_id

        tasks = [
            _ContendingDbTask(
                slot_id=i,
                work_dir=str(tmp_path),
                run_key=run_key,
                sleep_seconds=0.06,
            )
            for i in range(16)
        ]
        summaries = await asyncio.wait_for(
            asyncio.gather(
                *(
                    run_task(
                        temporal_env.client,
                        t,
                        options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                    )
                    for t in tasks
                )
            ),
            timeout=60.0,
        )

        assert all(s.succeeded() for s in summaries)
        assert _TRACKER.total_entries[run_key] == 16
        assert _TRACKER.peak[run_key] <= 2
        assert _TRACKER.active[run_key] == 0

        current_handle = temporal_env.client.get_workflow_handle(rm_id)
        desc = await current_handle.describe()
        assert desc.run_id != initial_run_id, "Expected at least one CAN rotation"

        state: ResourceState = await current_handle.query(
            ResourceManagerWorkflow.get_state
        )
        assert state.leases == {}
        assert state.waiters == {}


@pytest.mark.fault
async def test_transient_rpc_errors_during_acquire_recover_cleanly(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Transient Temporal RPC errors during acquire_resources must retry and succeed."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-rpc-acq-{run_key}"
    rm_id = f"rm-rpc-acq-{run_key}"

    injected_errors = [
        RPCError("simulated unavailable", RPCStatusCode.UNAVAILABLE, b""),
        RPCError("simulated exhausted", RPCStatusCode.RESOURCE_EXHAUSTED, b""),
    ]
    orig_get_handle = temporal_env.client.get_workflow_handle

    def _faulty_get_handle(wf_id: str, *args: Any, **kwargs: Any) -> Any:
        handle = orig_get_handle(wf_id, *args, **kwargs)
        if wf_id != rm_id:
            return handle
        orig_update = handle.execute_update

        async def _flaky_update(update: Any, *u_args: Any, **u_kwargs: Any) -> Any:
            if update == "try_acquire" and injected_errors:
                raise injected_errors.pop(0)
            return await orig_update(update, *u_args, **u_kwargs)

        handle.execute_update = _flaky_update  # type: ignore[method-assign]
        return handle

    async with create_worker(temporal_env.client, task_queue=queue):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
        )
        with patch.object(
            temporal_env.client, "get_workflow_handle", side_effect=_faulty_get_handle
        ):
            summary = await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    _ContendingDbTask(
                        slot_id=1,
                        work_dir=str(tmp_path),
                        run_key=run_key,
                        sleep_seconds=0.05,
                    ),
                    options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                ),
                timeout=30.0,
            )

        assert summary.succeeded()
        assert not injected_errors
        state: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}


@pytest.mark.fault
async def test_transient_renewal_outage_does_not_kill_healthy_task_within_ttl(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """A transient RPC failure on renew_resource_lease must NOT kill a healthy task
    whose lease is still valid well within its TTL.

    Simulates a brief renewal outage exceeding renew_resource_lease's retry budget
    (10 attempts) while lease_ttl_seconds=60s is still valid.
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-renew-blip-{run_key}"
    rm_id = f"rm-renew-blip-{run_key}"

    # Simulate renew_resource_lease exhausting its retry budget during a transient
    # frontend outage while the lease itself is still held on ResourceManagerWorkflow
    # (60s TTL). Raising a non-retryable ApplicationError from the mocked update call
    # surfaces the exact same ActivityError in DAGWorkflow._renew_lease_loop as
    # exhausting maximum_attempts=10 on RPCError(UNAVAILABLE), without waiting 62s.
    from temporalio.exceptions import ApplicationError

    renew_failures_remaining = 1
    orig_get_handle = temporal_env.client.get_workflow_handle

    def _faulty_get_handle(wf_id: str, *args: Any, **kwargs: Any) -> Any:
        handle = orig_get_handle(wf_id, *args, **kwargs)
        if wf_id != rm_id:
            return handle
        orig_update = handle.execute_update

        async def _flaky_renew(update: Any, *u_args: Any, **u_kwargs: Any) -> Any:
            nonlocal renew_failures_remaining
            if update == "renew_lease" and renew_failures_remaining > 0:
                renew_failures_remaining -= 1
                raise ApplicationError(
                    "simulated transient frontend outage exhausting retries",
                    type="SimulatedTransientOutage",
                    non_retryable=True,
                )
            return await orig_update(update, *u_args, **u_kwargs)

        handle.execute_update = _flaky_renew  # type: ignore[method-assign]
        return handle

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.25,
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=60.0,
        )
        # Task takes 15s (well inside 60s TTL); first renewal fires at 0.3s and
        # encounters transient unavailability. We shorten retry wait by only checking
        # whether the renewal failure kills the task before it finishes.
        task = _ContendingDbTask(
            slot_id=1,
            work_dir=str(tmp_path),
            run_key=run_key,
            sleep_seconds=3.0,
            config=TaskConfig(resources={"db": 1}, heartbeat_timeout_seconds=3),
        )
        # Force renew_resource_lease to fail immediately with a transient-like non-lease-loss
        # error or verify with fast retries: to avoid waiting 60s in test, inject a non-NOT_FOUND
        # RPCError on all attempts of the first renewal tick, then recover.
        with patch.object(
            temporal_env.client, "get_workflow_handle", side_effect=_faulty_get_handle
        ):
            summary = await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    task,
                    options=RunOptions(
                        task_queue=queue,
                        resource_manager_id=rm_id,
                        lease_renew_interval_seconds=0.2,
                        fail_workflow_on_task_error=False,
                    ),
                ),
                timeout=45.0,
            )

        assert summary.succeeded(), (
            f"Healthy task killed by transient renewal error despite 60s TTL:\n"
            f"{summary.format()}"
        )
        state: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
        assert state.leases == {}


@pytest.mark.fault
async def test_cancellation_storm_while_waiting_and_running_leaks_zero_leases(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Cancelling half of 10 contending DAGs (both holders and queued waiters) leaks 0 leases."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-cstorm-{run_key}"
    rm_id = f"rm-cstorm-{run_key}"
    _TRACKER.reset(run_key)

    gate0_key = f"cstorm-0-{run_key}"
    gate1_key = f"cstorm-1-{run_key}"
    started0, release0 = threading.Event(), threading.Event()
    started1, release1 = threading.Event(), threading.Event()
    _HOLD_EVENTS[gate0_key] = (started0, release0)
    _HOLD_EVENTS[gate1_key] = (started1, release1)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        max_concurrent_activities=16,
        heartbeat_interval_seconds=0.2,
    ):
        try:
            rm = await ensure_resource_manager(
                temporal_env.client,
                capacity={"db": 2},
                workflow_id=rm_id,
                task_queue=queue,
                continue_as_new_threshold=12,
            )

            # Start 2 deterministically gated holders so slots stay occupied
            # until all 8 waiters are queued and cancellations are dispatched.
            handles = []
            for idx, gkey in enumerate((gate0_key, gate1_key)):
                h = await temporal_env.client.start_workflow(
                    DAGWorkflow.run,
                    DAGRunInput(
                        root=TaskSpec.from_task(
                            _GatedDbTask(gate_key=gkey, work_dir=str(tmp_path))
                        ),
                        resource_manager_id=rm_id,
                    ),
                    id=f"cstorm-{run_key}-{idx}",
                    task_queue=queue,
                )
                handles.append(h)

            assert await asyncio.to_thread(started0.wait, 10.0)
            assert await asyncio.to_thread(started1.wait, 10.0)

            for i in range(2, 10):
                t = _ContendingDbTask(
                    slot_id=i,
                    work_dir=str(tmp_path),
                    run_key=run_key,
                    sleep_seconds=0.08,
                )
                h = await temporal_env.client.start_workflow(
                    DAGWorkflow.run,
                    DAGRunInput(root=TaskSpec.from_task(t), resource_manager_id=rm_id),
                    id=f"cstorm-{run_key}-{i}",
                    task_queue=queue,
                )
                handles.append(h)

            # Wait until both slots are held and all 8 waiters are queued
            for _ in range(200):
                st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
                if len(st.leases) == 2 and len(st.waiters) == 8:
                    break
                await asyncio.sleep(0.05)
            assert len(st.leases) == 2
            assert len(st.waiters) == 8

            # Cancel one active holder (index 0) and 4 waiters (indices 3, 5, 7, 9)
            cancel_indices = {0, 3, 5, 7, 9}
            await asyncio.gather(*(handles[i].cancel() for i in cancel_indices))

            # Confirm all cancelled workflows fail cleanly before releasing holder 1
            for i in sorted(cancel_indices):
                with pytest.raises(WorkflowFailureError):
                    await asyncio.wait_for(handles[i].result(), timeout=30.0)

            release1.set()
            for i, h in enumerate(handles):
                if i not in cancel_indices:
                    res = await asyncio.wait_for(h.result(), timeout=30.0)
                    assert res.succeeded(), res.format()

            # Give any trailing shielded release signals a moment to settle
            for _ in range(100):
                st = await rm.query(ResourceManagerWorkflow.get_state)
                if not st.leases and not st.waiters:
                    break
                await asyncio.sleep(0.05)

            assert _TRACKER.peak[run_key] <= 2
            assert st.leases == {}
            assert st.waiters == {}
        finally:
            release0.set()
            release1.set()


@pytest.mark.fault
async def test_hard_terminated_dag_lease_self_heals_via_ttl_and_unblocks_waiter(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Hard-terminating a DAG holding a lease bypasses finally; TTL expiry must unblock waiters."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-term-{run_key}"
    rm_id = f"rm-term-{run_key}"
    gate_key = f"term-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _HOLD_EVENTS[gate_key] = (started, release)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        try:
            rm = await ensure_resource_manager(
                temporal_env.client,
                capacity={"db": 1},
                workflow_id=rm_id,
                task_queue=queue,
                lease_ttl_seconds=1.5,
            )

            holder_task = _GatedDbTask(gate_key=gate_key, work_dir=str(tmp_path))
            holder_handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(holder_task),
                    resource_manager_id=rm_id,
                    lease_renew_interval_seconds=None,
                ),
                id=f"term-holder-{run_key}",
                task_queue=queue,
            )

            assert await asyncio.to_thread(started.wait, 10.0)

            # Queue a waiter behind the holder
            waiter_task = _ContendingDbTask(
                slot_id=2,
                work_dir=str(tmp_path),
                run_key=run_key,
                sleep_seconds=0.05,
            )
            waiter_handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(waiter_task),
                    resource_manager_id=rm_id,
                ),
                id=f"term-waiter-{run_key}",
                task_queue=queue,
            )

            for _ in range(200):
                st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
                if st.waiters:
                    break
                await asyncio.sleep(0.05)
            assert st.waiters

            # Hard-terminate the holder (finally block NEVER executes!)
            await holder_handle.terminate(reason="simulated hard kill")
            desc = await holder_handle.describe()
            assert desc.status == WorkflowExecutionStatus.TERMINATED

            # Waiter must automatically acquire once the 1.5s lease TTL expires
            waiter_summary = await asyncio.wait_for(
                waiter_handle.result(), timeout=15.0
            )
            assert waiter_summary.succeeded()

            final_state: ResourceState = await rm.query(
                ResourceManagerWorkflow.get_state
            )
            assert final_state.leases == {}
            assert final_state.waiters == {}

            await replay_workflow_from_env(
                temporal_env.client, rm_id, [ResourceManagerWorkflow]
            )
        finally:
            release.set()


@pytest.mark.fault
async def test_live_capacity_churn_and_pool_removal_under_contention(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Shrinking capacity or removing a pool fails impossible waiters fast without harming valid ones."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-rm-churn-{run_key}"
    rm_id = f"rm-churn-{run_key}"
    gate_key = f"churn-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _HOLD_EVENTS[gate_key] = (started, release)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.2,
    ):
        try:
            rm = await ensure_resource_manager(
                temporal_env.client,
                capacity={"db": 2, "temp": 1},
                workflow_id=rm_id,
                task_queue=queue,
            )

            # Hold 1 unit of db so a db=2 waiter must block
            holder = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(
                        _GatedDbTask(gate_key=gate_key, work_dir=str(tmp_path))
                    ),
                    resource_manager_id=rm_id,
                ),
                id=f"churn-holder-{run_key}",
                task_queue=queue,
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            big_task = _ContendingDbTask(
                slot_id=10,
                work_dir=str(tmp_path),
                run_key=run_key,
                sleep_seconds=0.05,
                config=TaskConfig(resources={"db": 2}),
            )
            small_task = _ContendingDbTask(
                slot_id=11,
                work_dir=str(tmp_path),
                run_key=run_key,
                sleep_seconds=0.05,
                config=TaskConfig(resources={"db": 1}),
            )
            big_wf = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(big_task),
                    resource_manager_id=rm_id,
                    fail_workflow_on_task_error=False,
                ),
                id=f"churn-big-{run_key}",
                task_queue=queue,
            )
            # Wait for big_wf to queue
            for _ in range(200):
                st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
                if st.waiters:
                    break
                await asyncio.sleep(0.05)
            assert st.waiters

            # Shrink db from 2 -> 1 and remove temp pool
            await rm.signal(ResourceManagerWorkflow.set_capacity, {"db": 1})
            await rm.signal(ResourceManagerWorkflow.remove_capacity, ["temp"])

            big_res = await asyncio.wait_for(big_wf.result(), timeout=15.0)
            assert big_res.has_failures()
            big_outcome = big_res.outcomes[TaskSpec.from_task(big_task).task_id()]
            assert big_outcome.status == TaskStatus.FAILED
            assert big_outcome.error is not None
            assert "CapacityReducedError" in big_outcome.error

            # Release holder and verify small_task (db=1) succeeds cleanly
            release.set()
            assert (await asyncio.wait_for(holder.result(), timeout=15.0)).succeeded()
            small_res = await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    small_task,
                    options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                ),
                timeout=15.0,
            )
            assert small_res.succeeded()

            final_state: ResourceState = await rm.query(
                ResourceManagerWorkflow.get_state
            )
            assert final_state.leases == {}
            assert "temp" not in final_state.capacity
        finally:
            release.set()
