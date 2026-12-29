"""Fault tests for activity timeouts, cancellation, thread saturation, and target atomicity."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from pathlib import Path
import threading
import time
from typing import Any
import uuid

import pytest
from temporalio.client import WorkflowExecutionStatus, WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    FsspecTarget,
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    TaskStatus,
    create_worker,
    extract_summary_from_error,
    run_task,
)
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow

_HOOK_EVENTS: dict[str, list[str]] = {}
_SYNC_EVENTS: dict[str, threading.Event] = {}


@dataclass(frozen=True)
class _HeartbeatTimeoutTask(Task):
    out_file: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            auto_heartbeat=False,
            heartbeat_timeout_seconds=1,
            max_attempts=2,
            retry_initial_interval_seconds=0.1,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        ctx = self.execution_context()
        assert ctx is not None
        if ctx.attempt == 1:
            # Stall without heartbeating until Temporal fires Heartbeat timeout
            deadline = time.monotonic() + 5.0
            while not self.is_cancelled() and time.monotonic() < deadline:
                time.sleep(0.05)
            return
        self.output().write_text(f"recovered-on-attempt-{ctx.attempt}")


@dataclass(frozen=True)
class _TimeoutAlertTask(Task):
    run_key: str
    out_file: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            timeout_seconds=1,
            max_attempts=1,
            heartbeat_timeout_seconds=5,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def on_failure(self, error: BaseException) -> None:
        _HOOK_EVENTS.setdefault(self.run_key, []).append(
            f"on_failure:{type(error).__name__}"
        )

    def on_timeout(self, error: BaseException) -> None:
        _HOOK_EVENTS.setdefault(self.run_key, []).append(
            f"on_timeout:{type(error).__name__}"
        )

    def run(self) -> None:
        deadline = time.monotonic() + 5.0
        while not self.is_cancelled() and time.monotonic() < deadline:
            time.sleep(0.05)


@dataclass(frozen=True)
class _NonCooperativeHungSyncTask(Task):
    slot: int
    block_seconds: float = 4.0
    gate_key: str | None = None
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            timeout_seconds=1,
            max_attempts=1,
            heartbeat_timeout_seconds=1,
        )
    )

    def run(self) -> None:
        # Intentionally ignores self.is_cancelled() like a blocking C-extension or HTTP call
        if self.gate_key is not None:
            _SYNC_EVENTS[self.gate_key].wait(timeout=15.0)
        else:
            time.sleep(self.block_seconds)


@dataclass(frozen=True)
class _FastProbeTask(Task):
    out_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        self.output().write_text("probe-ok")


@dataclass(frozen=True)
class _CooperativeCancelTask(Task):
    run_key: str
    out_file: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(heartbeat_timeout_seconds=2)
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        _SYNC_EVENTS[f"{self.run_key}:started"].set()
        deadline = time.monotonic() + 15.0
        while time.monotonic() < deadline:
            if self.is_cancelled():
                _SYNC_EVENTS[f"{self.run_key}:cancelled"].set()
                return
            time.sleep(0.05)
        self.output().write_text("should-not-finish")


@pytest.mark.fault
async def test_heartbeat_timeout_and_retry_recovers_cleanly(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Task with auto_heartbeat=False that stalls triggers Heartbeat timeout and succeeds on retry."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-hb-to-{run_key}"
    out = tmp_path / "hb_recovered.txt"

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        summary = await asyncio.wait_for(
            run_task(
                temporal_env.client,
                _HeartbeatTimeoutTask(out_file=str(out)),
                options=RunOptions(task_queue=queue),
            ),
            timeout=15.0,
        )

    assert summary.succeeded(), summary.format()
    assert out.read_text() == "recovered-on-attempt-2"


@pytest.mark.fault
async def test_start_to_close_timeout_invokes_on_timeout_alert_hook(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """When a task exhausts StartToClose timeout on its final attempt, on_timeout must fire."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-to-hook-{run_key}"
    _HOOK_EVENTS[run_key] = []
    task = _TimeoutAlertTask(run_key=run_key, out_file=str(tmp_path / "never.txt"))

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.15,
    ):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    task,
                    options=RunOptions(task_queue=queue),
                ),
                timeout=15.0,
            )

    summary = extract_summary_from_error(exc_info.value)
    assert summary is not None
    assert (
        summary.outcomes[TaskSpec.from_task(task).task_id()].status == TaskStatus.FAILED
    )
    assert _HOOK_EVENTS[run_key] == ["on_timeout:TimeoutError"], (
        f"Expected on_timeout:TimeoutError hook, got {_HOOK_EVENTS[run_key]!r}"
    )


@pytest.mark.fault
async def test_non_cooperative_sync_timeouts_do_not_starve_worker_thread_pool(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Default worker pool headroom prevents zombie sync threads from stalling fast tasks,
    and explicit pool saturation is detected via zombie tracking + /readyz 503.
    """
    from concurrent.futures import ThreadPoolExecutor

    import httpx

    from gooigi.worker import running_worker_health_server

    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-zombies-{run_key}"
    probe_out = tmp_path / "probe.txt"

    # Part A: Default create_worker() thread-pool headroom keeps fast tasks unblocked
    # even while 2 zombie sync threads remain deterministically blocked on gate_a.
    gate_a_key = f"{run_key}:hung_a"
    gate_a = threading.Event()
    _SYNC_EVENTS[gate_a_key] = gate_a
    try:
        async with create_worker(
            temporal_env.client,
            task_queue=queue,
            max_concurrent_activities=2,
            heartbeat_interval_seconds=0.15,
        ):
            hung_runs = [
                run_task(
                    temporal_env.client,
                    _NonCooperativeHungSyncTask(slot=i, gate_key=gate_a_key),
                    options=RunOptions(
                        task_queue=queue, fail_workflow_on_task_error=False
                    ),
                )
                for i in range(2)
            ]
            hung_results = await asyncio.wait_for(
                asyncio.gather(*hung_runs), timeout=15.0
            )
            assert all(r.has_failures() for r in hung_results)

            # Fast probe must complete while gate_a is still unreleased (if the pool
            # were starved, it would stall for the full 15s gate timeout).
            probe_res = await asyncio.wait_for(
                run_task(
                    temporal_env.client,
                    _FastProbeTask(out_file=str(probe_out)),
                    options=RunOptions(task_queue=queue),
                ),
                timeout=8.0,
            )
            assert probe_res.succeeded()
    finally:
        gate_a.set()

    # Part B: Explicit 2-thread pool saturation flips /readyz to 503 until zombies exit
    queue_b = f"fault-zombies-sat-{run_key}"
    gate_b_key = f"{run_key}:hung_b"
    gate_b = threading.Event()
    _SYNC_EVENTS[gate_b_key] = gate_b
    try:
        with ThreadPoolExecutor(max_workers=2) as tiny_pool:
            worker = create_worker(
                temporal_env.client,
                task_queue=queue_b,
                max_concurrent_activities=2,
                activity_executor=tiny_pool,
                heartbeat_interval_seconds=0.15,
            )
            worker_activities = getattr(worker, "_gooigi_activities", None)
            assert worker_activities is not None

            async with (
                worker,
                running_worker_health_server(
                    temporal_env.client,
                    host="127.0.0.1",
                    port=0,
                    is_ready=lambda: not worker_activities.is_thread_pool_saturated(),
                ) as (h_host, h_port),
                httpx.AsyncClient(base_url=f"http://{h_host}:{h_port}") as http,
            ):
                assert (await http.get("/readyz")).status_code == 200
                hung_b = await asyncio.wait_for(
                    asyncio.gather(
                        *(
                            run_task(
                                temporal_env.client,
                                _NonCooperativeHungSyncTask(
                                    slot=10 + i, gate_key=gate_b_key
                                ),
                                options=RunOptions(
                                    task_queue=queue_b,
                                    fail_workflow_on_task_error=False,
                                ),
                            )
                            for i in range(2)
                        )
                    ),
                    timeout=15.0,
                )
                assert all(r.has_failures() for r in hung_b)
                # Wait for worker heartbeat to observe timeout cancellation while
                # the zombie threads remain deterministically blocked on gate_b.
                for _ in range(100):
                    if worker_activities.is_thread_pool_saturated():
                        break
                    await asyncio.sleep(0.1)
                assert worker_activities.zombie_sync_threads >= 2
                assert (await http.get("/readyz")).status_code == 503

                # Release the blocking threads and verify /readyz recovers to 200
                gate_b.set()
                for _ in range(100):
                    if not worker_activities.is_thread_pool_saturated():
                        break
                    await asyncio.sleep(0.1)
                assert worker_activities.zombie_sync_threads == 0
                assert (await http.get("/readyz")).status_code == 200
    finally:
        gate_b.set()


@pytest.mark.fault
async def test_cooperative_sync_task_exits_promptly_on_workflow_cancel(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Sync tasks polling is_cancelled() must observe cancellation quickly on workflow cancel."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"fault-coop-cancel-{run_key}"
    started = threading.Event()
    cancelled = threading.Event()
    _SYNC_EVENTS[f"{run_key}:started"] = started
    _SYNC_EVENTS[f"{run_key}:cancelled"] = cancelled

    task = _CooperativeCancelTask(run_key=run_key, out_file=str(tmp_path / "coop.txt"))

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(root=TaskSpec.from_task(task)),
            id=f"coop-cancel-{run_key}",
            task_queue=queue,
        )
        assert await asyncio.to_thread(started.wait, 10.0)
        await handle.cancel()

        assert await asyncio.to_thread(cancelled.wait, 5.0), (
            "Cooperative sync task did not observe is_cancelled() within 5s"
        )
        with pytest.raises(WorkflowFailureError):
            await asyncio.wait_for(handle.result(), timeout=10.0)
        desc = await handle.describe()
        assert desc.status == WorkflowExecutionStatus.CANCELED
        assert not (tmp_path / "coop.txt").exists()


@pytest.mark.fault
def test_local_and_fsspec_target_abort_never_exposes_corrupt_or_partial_target(
    tmp_path: Path,
) -> None:
    """Aborted writes on LocalTarget and FsspecTarget must never corrupt existing data or leave partial outputs."""

    def _abort_write(
        target: LocalTarget | FsspecTarget, content: str, msg: str, **open_kwargs: Any
    ) -> None:
        with target.open("w", **open_kwargs) as fh:
            fh.write(content)
            raise RuntimeError(msg)

    # 1. LocalTarget fresh aborted write -> exists() stays False and no .tmp files remain
    fresh = LocalTarget(str(tmp_path / "fresh.json"))
    with pytest.raises(RuntimeError, match="crash-fresh"):
        _abort_write(fresh, '{"partial": ', "crash-fresh")
    assert not fresh.exists()
    assert list(tmp_path.glob("*.tmp")) == []

    # 2. LocalTarget overwrite abort -> original valid content remains intact
    existing = LocalTarget(str(tmp_path / "existing.json"))
    existing.write_json({"version": 1, "ok": True})
    with pytest.raises(RuntimeError, match="crash-overwrite"):
        _abort_write(existing, "CORRUPT-DATA", "crash-overwrite")
    assert existing.read_json() == {"version": 1, "ok": True}
    assert list(tmp_path.glob("*.tmp")) == []

    # 3. LocalTarget exclusive create race ("x") raises FileExistsError without touching target
    with pytest.raises(FileExistsError):
        existing.open("x")
    assert existing.read_json() == {"version": 1, "ok": True}

    # 4. FsspecTarget (memory://) abort leaves target absent and preserves prior valid data
    pytest.importorskip("fsspec")
    mem_prefix = f"memory://fault-test-{uuid.uuid4().hex[:8]}"
    mem_fresh = FsspecTarget(f"{mem_prefix}/fresh.txt")
    with pytest.raises(RuntimeError, match="mem-crash"):
        _abort_write(mem_fresh, "partial", "mem-crash", encoding="utf-8")
    assert not mem_fresh.exists()

    mem_existing = FsspecTarget(f"{mem_prefix}/existing.txt")
    mem_existing.write_text("v1-good")
    with pytest.raises(RuntimeError, match="mem-overwrite-crash"):
        _abort_write(mem_existing, "corrupt", "mem-overwrite-crash", encoding="utf-8")
    assert mem_existing.read_text() == "v1-good"
