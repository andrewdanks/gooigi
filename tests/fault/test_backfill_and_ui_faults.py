"""Fault tests for BackfillWorkflow concurrency/cancellation and Web UI resilience."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import date, timedelta
from pathlib import Path
import threading
import time
from typing import Any
from unittest.mock import MagicMock, patch
import uuid

import httpx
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
    start_backfill_workflow,
)
from gooigi.resources import ResourceManagerWorkflow, ResourceState
from gooigi.spec import TaskSpec
from gooigi.ui import create_ui_app
from gooigi.ui.service import GooigiInspector
from gooigi.workflow import DAGRunInput, DAGWorkflow

_BF_GATES: dict[str, tuple[threading.Event, threading.Event]] = {}


@dataclass(frozen=True)
class _GatedFailingPartitionTask(Task):
    day: date
    gate_key: str
    work_dir: str
    fail_on_release: bool = True

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bf_gate_{self.day.isoformat()}.txt")

    def run(self) -> None:
        started, release = _BF_GATES[self.gate_key]
        started.set()
        release.wait(timeout=15.0)
        if self.fail_on_release:
            raise RuntimeError(f"partition-failed:{self.day.isoformat()}")
        self.output().write_text("ok")


@dataclass(frozen=True)
class _SlowResourcePartitionTask(Task):
    day: date
    gate_key: str
    work_dir: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            resources={"db": 1}, heartbeat_timeout_seconds=2
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bf_slow_{self.day.isoformat()}.txt")

    def run(self) -> None:
        started, release = _BF_GATES[self.gate_key]
        started.set()
        deadline = time.monotonic() + 20.0
        while not release.is_set() and time.monotonic() < deadline:
            if self.is_cancelled():
                return
            time.sleep(0.05)
        self.output().write_text(self.day.isoformat())


@dataclass(frozen=True)
class _TerminatablePartitionTask(Task):
    day: date
    gate_key: str
    work_dir: str
    block_day: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bf_term_{self.day.isoformat()}.txt")

    def run(self) -> None:
        if self.day.isoformat() == self.block_day:
            started, release = _BF_GATES[self.gate_key]
            started.set()
            release.wait(timeout=15.0)
        self.output().write_text(self.day.isoformat())


@pytest.mark.fault
async def test_overlapping_deduplicate_backfill_does_not_mark_running_failing_partition_already_done(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """When Backfill 2 with deduplicate=True collides with a still-RUNNING partition from
    Backfill 1 that subsequently FAILS, Backfill 2 must NOT falsely report ALREADY_DONE/succeeded!
    """
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-bf-overlap-{run_key}"
    prefix = f"bf-overlap-{run_key}"
    gate_key = f"bf-overlap-gate-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _BF_GATES[gate_key] = (started, release)

    p1 = _GatedFailingPartitionTask(
        day=date(2026, 8, 1),
        gate_key=gate_key,
        work_dir=str(tmp_path),
        fail_on_release=True,
    )
    p1_id = TaskSpec.from_task(p1).task_id()

    async with create_worker(temporal_env.client, task_queue=queue):
        try:
            bf1 = await start_backfill_workflow(
                temporal_env.client,
                [p1],
                options=RunOptions(task_queue=queue),
                deduplicate=True,
                workflow_id_prefix=prefix,
                workflow_id=f"bf1-{run_key}",
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            # While p1 is actively RUNNING (and will fail!), start overlapping Backfill 2
            bf2 = await start_backfill_workflow(
                temporal_env.client,
                [p1],
                options=RunOptions(task_queue=queue),
                deduplicate=True,
                workflow_id_prefix=prefix,
                workflow_id=f"bf2-{run_key}",
            )

            # Wait until bf2 has actually collided and scheduled await_existing_dag_workflow
            # while p1 is still running, then release p1 so it fails.
            for _ in range(200):
                bf2_desc = await bf2.describe()
                if any(
                    pa.activity_type.name == "await_existing_dag_workflow"
                    for pa in bf2_desc.raw_description.pending_activities
                ):
                    break
                await asyncio.sleep(0.05)
            release.set()

            res1 = await asyncio.wait_for(bf1.result(), timeout=20.0)
            res2 = await asyncio.wait_for(bf2.result(), timeout=20.0)

            assert res1.failed == 1
            assert res1.results[p1_id].has_failures()
            # Production invariant: Backfill 2 must NOT claim p1 succeeded / ALREADY_DONE!
            assert res2.failed == 1, (
                f"Overlapping deduplicate=True backfill falsely reported a running+failing "
                f"partition as succeeded! status={res2}"
            )
            assert res2.succeeded == 0
        finally:
            release.set()


@pytest.mark.fault
async def test_backfill_cancellation_propagates_to_children_and_releases_resources(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Cancelling BackfillWorkflow cancels active child DAGs and frees all held resource leases."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-bf-cancel-{run_key}"
    rm_id = f"rm-bf-cancel-{run_key}"
    bf_id = f"bf-cancel-{run_key}"
    gate_key = f"bf-cancel-gate-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _BF_GATES[gate_key] = (started, release)

    tasks = [
        _SlowResourcePartitionTask(
            day=date(2026, 9, 1) + timedelta(days=i),
            gate_key=gate_key,
            work_dir=str(tmp_path),
        )
        for i in range(6)
    ]

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.15,
    ):
        try:
            rm = await ensure_resource_manager(
                temporal_env.client,
                capacity={"db": 2},
                workflow_id=rm_id,
                task_queue=queue,
            )
            bf = await start_backfill_workflow(
                temporal_env.client,
                tasks,
                options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                max_concurrency=2,
                workflow_id=bf_id,
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            # Wait until both resource leases are held by the 2 active child DAGs
            for _ in range(200):
                st: ResourceState = await rm.query(ResourceManagerWorkflow.get_state)
                if len(st.leases) == 2:
                    break
                await asyncio.sleep(0.05)
            assert len(st.leases) == 2

            await bf.cancel()
            with pytest.raises(WorkflowFailureError):
                await asyncio.wait_for(bf.result(), timeout=20.0)

            bf_desc = await bf.describe()
            assert bf_desc.status == WorkflowExecutionStatus.CANCELED

            # All leases held by child DAGs must be released promptly
            for _ in range(200):
                st = await rm.query(ResourceManagerWorkflow.get_state)
                if not st.leases and not st.waiters:
                    break
                await asyncio.sleep(0.05)
            assert st.leases == {}
            assert st.waiters == {}

            # Remaining 4 queued partitions must never have materialized outputs
            assert list(tmp_path.glob("bf_slow_*.txt")) == []
        finally:
            release.set()


@pytest.mark.fault
async def test_backfill_isolates_hard_terminated_child_workflow(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Hard-terminating one child DAG mid-backfill records it as FAILED without crashing siblings."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-bf-term-{run_key}"
    bf_id = f"bf-term-{run_key}"
    gate_key = f"bf-term-gate-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _BF_GATES[gate_key] = (started, release)

    days = [date(2026, 10, 1), date(2026, 10, 2), date(2026, 10, 3)]
    tasks = [
        _TerminatablePartitionTask(
            day=d,
            gate_key=gate_key,
            work_dir=str(tmp_path),
            block_day="2026-10-02",
        )
        for d in days
    ]
    victim_tid = TaskSpec.from_task(tasks[1]).task_id()
    victim_digest = victim_tid.rsplit(":", 1)[-1]
    victim_child_id = f"{bf_id}-p1-_TerminatablePartitionTask-{victim_digest}"

    async with create_worker(temporal_env.client, task_queue=queue):
        try:
            bf = await start_backfill_workflow(
                temporal_env.client,
                tasks,
                options=RunOptions(task_queue=queue),
                max_concurrency=3,
                workflow_id=bf_id,
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            child_handle = temporal_env.client.get_workflow_handle(victim_child_id)
            await child_handle.terminate(reason="simulated operator kill")

            status = await asyncio.wait_for(bf.result(), timeout=15.0)
            assert status.total == 3
            assert status.completed == 3
            assert status.succeeded == 2
            assert status.failed == 1
            assert status.failed_task_ids == [victim_tid]
            assert (tmp_path / "bf_term_2026-10-01.txt").exists()
            assert (tmp_path / "bf_term_2026-10-03.txt").exists()
        finally:
            release.set()


@pytest.mark.fault
async def test_ui_truncated_closed_history_caches_snapshot_without_thundering_herd() -> (
    None
):
    """Repeated UI polls for a closed DAG whose history was truncated must NOT re-fetch
    10,000 events from Temporal on every request.
    """
    from gooigi.models import DAGSnapshot, TaskNodeSnapshot

    fake_client = MagicMock()
    fake_client.namespace = "default"
    inspector = GooigiInspector(fake_client)

    fake_handle = MagicMock()
    fake_desc = MagicMock()
    fake_desc.id = "wf-big-closed"
    fake_desc.run_id = "run-1"
    fake_desc.workflow_type = "DAGWorkflow"
    fake_desc.status = WorkflowExecutionStatus.COMPLETED
    fake_desc.task_queue = "default"
    fake_desc.start_time = None
    fake_desc.close_time = None
    fake_desc.raw_description.pending_activities = []

    async def _static_summary() -> str:
        return "BigDag()"

    fake_desc.static_summary = _static_summary

    async def _describe() -> Any:
        return fake_desc

    async def _result() -> dict[str, Any]:
        return {
            "root_task_id": "m.Big:1111111111111111",
            "outcomes": {
                "m.Big:1111111111111111": {
                    "task_id": "m.Big:1111111111111111",
                    "status": "SUCCEEDED",
                    "error": None,
                }
            },
        }

    fake_handle.describe = _describe
    fake_handle.result = _result
    fake_client.get_workflow_handle = MagicMock(return_value=fake_handle)

    reconstruct_calls = 0

    async def _fake_reconstruct(
        *_args: Any, **_kwargs: Any
    ) -> tuple[DAGSnapshot, bool]:
        nonlocal reconstruct_calls
        reconstruct_calls += 1
        snap = DAGSnapshot(
            root_task_id="m.Big:1111111111111111",
            nodes={
                "m.Big:1111111111111111": TaskNodeSnapshot(
                    task_id="m.Big:1111111111111111",
                    label="Big()",
                    class_name="Big",
                    module="m",
                    status=TaskStatus.SUCCEEDED,
                )
            },
        )
        return snap, True  # truncated=True

    with patch.object(
        inspector, "_reconstruct_snapshot_from_history", side_effect=_fake_reconstruct
    ):
        for _ in range(5):
            detail = await inspector.get_run_detail("wf-big-closed")
            assert detail["total_tasks"] == 1
            assert detail["history_truncated"] is True

    assert reconstruct_calls == 1, (
        f"Truncated closed DAG bypassed cache and re-fetched history {reconstruct_calls} times!"
    )


@pytest.mark.fault
async def test_ui_inspector_survives_transient_query_timeouts_by_falling_back_to_history(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """When live get_dag_snapshot queries fail with RPC timeout, UI falls back cleanly to history."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-ui-fb-{run_key}"
    wf_id = f"ui-fb-{run_key}"
    gate_key = f"ui-fb-gate-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _BF_GATES[gate_key] = (started, release)

    task = _GatedFailingPartitionTask(
        day=date(2026, 11, 1),
        gate_key=gate_key,
        work_dir=str(tmp_path),
        fail_on_release=False,
    )
    app = create_ui_app(temporal_env.client)

    orig_get_handle = temporal_env.client.get_workflow_handle

    def _timeout_query_handle(w_id: str, *args: Any, **kwargs: Any) -> Any:
        h = orig_get_handle(w_id, *args, **kwargs)
        if w_id != wf_id:
            return h

        async def _boom_query(*_q_args: Any, **_q_kwargs: Any) -> Any:
            raise RPCError(
                "simulated query timeout", RPCStatusCode.DEADLINE_EXCEEDED, b""
            )

        h.query = _boom_query  # type: ignore[method-assign]
        return h

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        try:
            handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(root=TaskSpec.from_task(task)),
                id=wf_id,
                task_queue=queue,
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            with patch.object(
                temporal_env.client,
                "get_workflow_handle",
                side_effect=_timeout_query_handle,
            ):
                resp = await http.get("/api/runs/detail", params={"workflow_id": wf_id})

            assert resp.status_code == 200
            body = resp.json()
            assert body["query_source"] == "history"
            assert body["total_tasks"] == 1
            assert body["counts"]["RUNNING"] == 1

            release.set()
            assert (await asyncio.wait_for(handle.result(), timeout=15.0)).succeeded()
        finally:
            release.set()
