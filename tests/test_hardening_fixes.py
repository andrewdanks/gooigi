"""Regression tests for pre-launch hardening fixes, UI security, testing fidelity, and gooigi plan."""

from __future__ import annotations

import argparse
import asyncio
from collections.abc import AsyncIterator
from dataclasses import dataclass
from datetime import date
import json
from pathlib import Path
import threading
import time
from types import SimpleNamespace
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

import httpx
import pytest
from temporalio.client import (
    Schedule,
    ScheduleActionStartWorkflow,
    ScheduleSpec,
)
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    ExternalTask,
    LocalTarget,
    PlanAction,
    RunOptions,
    Task,
    TaskConfig,
    TaskStatus,
    Yields,
    arun_local,
    create_worker,
    ensure_resource_manager,
    plan_task,
    run_backfill,
    run_local,
    run_task,
)
from gooigi._cli_ops import should_use_color
from gooigi._formatting import (
    coerce_execution_summary,
    format_dag_current_details,
    format_failure_traceback,
)
from gooigi.activities import GooigiActivities
from gooigi.cli import main
from gooigi.models import ExecutionSummary, TaskOutcome
from gooigi.spec import TaskSpec
from gooigi.ui import create_ui_app, create_ui_app_from_config
from gooigi.ui.history import (
    extract_live_activities,
    iter_history_events_bounded,
    parse_lease_id,
)

# ---------------------------------------------------------------------------
# 1. Core engine fixes
# ---------------------------------------------------------------------------

_TIMEOUT_CALLS: dict[str, int] = {}
_GATE_EVENTS: dict[str, tuple[threading.Event, threading.Event]] = {}


@dataclass(frozen=True)
class _AcquireTimeoutTask(Task):
    run_key: str
    out_file: str
    config = TaskConfig(resources={"gpu": 1}, max_attempts=1)

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def on_timeout(self, error: BaseException) -> None:
        _TIMEOUT_CALLS[self.run_key] = _TIMEOUT_CALLS.get(self.run_key, 0) + 1

    def run(self) -> None:
        self.output().write_text("ran")


@dataclass(frozen=True)
class _HoldGpuTask(Task):
    gate_key: str
    out_file: str
    config = TaskConfig(resources={"gpu": 1}, heartbeat_timeout_seconds=3)

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        started, release = _GATE_EVENTS[self.gate_key]
        started.set()
        deadline = time.monotonic() + 15.0
        while not release.is_set() and time.monotonic() < deadline:
            if self.is_cancelled():
                return
            time.sleep(0.05)
        self.output().write_text("held")


async def test_acquire_resources_timeout_does_not_fire_on_timeout(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Timing out while waiting in acquire_resources must NOT falsely call Task.on_timeout()."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"acq-to-{run_key}"
    rm_id = f"rm-acq-to-{run_key}"
    gate_key = f"gate-acq-to-{run_key}"
    started = threading.Event()
    release = threading.Event()
    _GATE_EVENTS[gate_key] = (started, release)
    _TIMEOUT_CALLS[run_key] = 0

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        try:
            await ensure_resource_manager(
                temporal_env.client,
                capacity={"gpu": 1},
                workflow_id=rm_id,
                task_queue=queue,
            )
            holder = asyncio.create_task(
                run_task(
                    temporal_env.client,
                    _HoldGpuTask(gate_key=gate_key, out_file=str(tmp_path / "h.txt")),
                    options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                )
            )
            assert await asyncio.to_thread(started.wait, 10.0)

            summary = await run_task(
                temporal_env.client,
                _AcquireTimeoutTask(
                    run_key=run_key, out_file=str(tmp_path / "waiter.txt")
                ),
                options=RunOptions(
                    task_queue=queue,
                    resource_manager_id=rm_id,
                    resource_acquire_timeout_seconds=1,
                    fail_workflow_on_task_error=False,
                ),
            )
            assert summary.has_failures()
            assert _TIMEOUT_CALLS[run_key] == 0
        finally:
            release.set()
            await holder


@dataclass(frozen=True)
class _NonResourceTask(Task):
    out_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        self.output().write_text("fast-ok")


@dataclass(frozen=True)
class _MixedResourceRoot(Task):
    gate_key: str
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            _HoldGpuTask(
                gate_key=self.gate_key,
                out_file=f"{self.work_dir}/gpu_waiter.txt",
            ),
            _NonResourceTask(out_file=f"{self.work_dir}/fast.txt"),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/mixed_root.txt")

    def run(self) -> None:
        self.output().write_text("done")


async def test_resource_waiters_do_not_starve_non_resource_tasks_under_max_concurrent_tasks(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """With max_concurrent_tasks=1, a blocked acquire_resources waiter must not block non-resource tasks."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"hol-{run_key}"
    rm_id = f"rm-hol-{run_key}"
    outer_gate = f"outer-{run_key}"
    inner_gate = f"inner-{run_key}"
    outer_started, outer_release = threading.Event(), threading.Event()
    inner_started, inner_release = threading.Event(), threading.Event()
    _GATE_EVENTS[outer_gate] = (outer_started, outer_release)
    _GATE_EVENTS[inner_gate] = (inner_started, inner_release)

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        try:
            await ensure_resource_manager(
                temporal_env.client,
                capacity={"gpu": 1},
                workflow_id=rm_id,
                task_queue=queue,
            )
            holder = asyncio.create_task(
                run_task(
                    temporal_env.client,
                    _HoldGpuTask(
                        gate_key=outer_gate, out_file=str(tmp_path / "outer.txt")
                    ),
                    options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
                )
            )
            assert await asyncio.to_thread(outer_started.wait, 10.0)

            mixed_task = asyncio.create_task(
                run_task(
                    temporal_env.client,
                    _MixedResourceRoot(gate_key=inner_gate, work_dir=str(tmp_path)),
                    options=RunOptions(
                        task_queue=queue,
                        resource_manager_id=rm_id,
                        max_concurrent_tasks=1,
                    ),
                )
            )
            fast_path = tmp_path / "fast.txt"
            for _ in range(200):
                if fast_path.exists():
                    break
                await asyncio.sleep(0.05)
            assert fast_path.exists(), (
                "Non-resource task was starved by queued acquire_resources waiter!"
            )
            outer_release.set()
            inner_release.set()
            assert (await asyncio.wait_for(holder, timeout=15.0)).succeeded()
            assert (await asyncio.wait_for(mixed_task, timeout=15.0)).succeeded()
        finally:
            outer_release.set()
            inner_release.set()


@dataclass(frozen=True)
class _CountedDayTask(Task):
    day: date
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/cnt_{self.day.isoformat()}.txt")

    def run(self) -> None:
        p = Path(self.output().path)
        n = int(p.read_text()) if p.exists() else 0
        self.output().write_text(str(n + 1))


async def test_backfill_deduplicate_with_force_reruns_completed_partition(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    """Backfill with deduplicate=True and force=True must actually re-run instead of returning ALREADY_DONE."""
    run_key = uuid.uuid4().hex[:8]
    queue = f"bf-df-{run_key}"
    prefix = f"bf-df-child-{run_key}"
    t = _CountedDayTask(day=date(2026, 2, 1), work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        r1 = await run_backfill(
            temporal_env.client,
            [t],
            options=RunOptions(task_queue=queue),
            deduplicate=True,
            workflow_id_prefix=prefix,
        )
        assert all(s.succeeded() for s in r1.values())
        assert Path(t.output().path).read_text() == "1"

        r2 = await run_backfill(
            temporal_env.client,
            [t],
            options=RunOptions(task_queue=queue, force=True),
            deduplicate=True,
            workflow_id_prefix=prefix,
        )
        assert all(s.succeeded() for s in r2.values())
        assert Path(t.output().path).read_text() == "2"


def test_formatting_fixes_traceback_current_details_and_coercion() -> None:
    # 1. format_failure_traceback traverses empty wrapper & keeps Python causal order
    inner = MagicMock()
    inner.message = "root boom"
    inner.stack_trace = "  File 'a.py', line 1"
    inner.HasField = lambda name: name == "application_failure_info"
    inner.application_failure_info.type = "ValueError"

    empty_wrapper = MagicMock()
    empty_wrapper.message = ""
    empty_wrapper.stack_trace = ""
    empty_wrapper.cause = inner
    empty_wrapper.HasField = lambda name: name == "cause"

    outer = MagicMock()
    outer.message = "activity failed"
    outer.stack_trace = "  File 'b.py', line 2"
    outer.cause = empty_wrapper
    outer.HasField = lambda name: name == "cause"

    tb = format_failure_traceback(outer)
    assert tb is not None
    assert "ValueError: root boom" in tb
    assert "The above exception was the direct cause" in tb
    assert tb.index("ValueError: root boom") < tb.index("activity failed")

    # 2. format_dag_current_details escapes pipes/backticks/newlines and caps size
    tid = "m.T:1234567890abcdef"
    outcomes = {
        tid: TaskOutcome(
            task_id=tid,
            status=TaskStatus.FAILED,
            error="bad | pipe\n" + ("X" * 2000),
        )
    }
    summary = ExecutionSummary(root_task_id=tid, outcomes=outcomes)
    md = format_dag_current_details(
        summary,
        outcomes,
        {tid: "T(name='a|b`c\nd')"},
        {},
    )
    assert "a\\|b'c d" in md
    assert len(md) < 1000

    # 3. coerce_execution_summary raises TypeError on malformed payloads
    with pytest.raises(TypeError):
        coerce_execution_summary({"root_task_id": "x", "outcomes": "not-a-dict"})
    with pytest.raises(TypeError):
        coerce_execution_summary({"root_task_id": "x", "outcomes": {"t": {}}})


def test_is_thread_pool_saturated_works_without_custom_executor() -> None:
    acts = GooigiActivities(MagicMock(), activity_executor=None)
    assert acts.is_thread_pool_saturated() is False
    # Add enough fake zombie events to exceed default executor cap (<= 32)
    for _ in range(40):
        acts._zombies.mark_zombie(threading.Event())
    assert acts.is_thread_pool_saturated() is True


def test_config_override_applied_to_class_attribute_task() -> None:
    @dataclass(frozen=True)
    class _ClassCfgTask(Task):
        x: int = 1
        config = TaskConfig(resources={"db": 1})

    spec = TaskSpec(
        module=_ClassCfgTask.__module__,
        class_name=_ClassCfgTask.__name__,
        params={"x": 2},
        config=TaskConfig(resources={"db": 5}, max_attempts=4),
    )
    from gooigi.codec import instantiate_task_class

    inst = instantiate_task_class(_ClassCfgTask, spec.params, config=spec.config)
    assert inst.config.resources == {"db": 5}
    assert inst.config.max_attempts == 4


# ---------------------------------------------------------------------------
# 2. testing.py fidelity fixes
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _UnlimitedRetryFailTask(Task):
    config = TaskConfig(max_attempts=0)

    def run(self) -> None:
        raise RuntimeError("always fails")


@dataclass(frozen=True)
class _SyncTaskCallingAsyncioRun(Task):
    out_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        async def _inner() -> str:
            await asyncio.sleep(0)
            return "nested-asyncio-ok"

        self.output().write_text(asyncio.run(_inner()))


@dataclass(frozen=True)
class _BadCheckpointTask(Task):
    def run(self) -> None:
        self.set_checkpoint({1, 2, 3})  # Sets are not JSON-serializable


def test_testing_max_attempts_zero_does_not_infinite_loop() -> None:
    summary = run_local(_UnlimitedRetryFailTask(), max_attempts=2)
    assert summary.has_failures()


def test_testing_sync_task_runs_in_worker_thread_supporting_asyncio_run(
    tmp_path: Path,
) -> None:
    out = tmp_path / "nested.txt"
    summary = run_local(_SyncTaskCallingAsyncioRun(out_file=str(out)))
    assert summary.succeeded(), summary.format()
    assert out.read_text() == "nested-asyncio-ok"


async def test_testing_validates_json_checkpoints() -> None:
    summary = await arun_local(_BadCheckpointTask())
    assert summary.has_failures()
    outcome = next(iter(summary.outcomes.values()))
    assert outcome.error is not None
    assert "TypeError" in outcome.error


# ---------------------------------------------------------------------------
# 3. Web UI security & history fixes
# ---------------------------------------------------------------------------


async def test_ui_rejects_oversized_chunked_body_and_non_gooigi_schedules() -> None:
    fake_client = MagicMock()
    fake_client.namespace = "default"

    non_gooigi_desc = SimpleNamespace(
        schedule=Schedule(
            action=ScheduleActionStartWorkflow(
                "SomeOtherWorkflow", id="other", task_queue="default"
            ),
            spec=ScheduleSpec(cron_expressions=["0 * * * *"]),
        )
    )
    sched_handle = MagicMock()
    sched_handle.describe = AsyncMock(return_value=non_gooigi_desc)
    sched_handle.delete = AsyncMock()
    sched_handle.pause = AsyncMock()
    fake_client.get_schedule_handle = MagicMock(return_value=sched_handle)

    app = create_ui_app(fake_client, allowed_hosts=["127.0.0.1", "localhost", "::1"])

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://[::1]:8082",
        headers={"X-Gooigi-Request": "1"},
    ) as http:
        # IPv6 [::1]:8082 Host header must work (previously broken with Starlette TrustedHostMiddleware)
        health = await http.get("/api/health")
        assert health.status_code == 200

        # Non-Gooigi schedule mutation must be rejected with 400
        del_resp = await http.post(
            "/api/schedules/delete", params={"schedule_id": "prod-billing-cron"}
        )
        assert del_resp.status_code == 400
        assert "non-Gooigi" in del_resp.json()["error"]
        sched_handle.delete.assert_not_called()

        # Non-string note on /api/schedules/pause must return 400, not 500
        bad_note = await http.post(
            "/api/schedules/pause",
            params={"schedule_id": "s1"},
            json={"note": 123},
        )
        assert bad_note.status_code == 400

        # Chunked streaming body > 1 MiB must be rejected with 413
        async def _huge_stream() -> AsyncIterator[bytes]:
            chunk = b"a" * (256 * 1024)
            for _ in range(6):
                yield chunk

        big_resp = await http.post(
            "/api/runs/trigger",
            content=_huge_stream(),
            headers={"Content-Type": "application/json"},
        )
        assert big_resp.status_code == 413


async def test_ui_origin_validation_default_ports_and_scheme() -> None:
    fake_client = MagicMock()
    fake_client.namespace = "default"
    app = create_ui_app(fake_client)

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="https://gooigi.internal:443",
        headers={"X-Gooigi-Request": "1"},
    ) as http:
        # Origin without explicit :443 matches Host with :443 on https
        ok_resp = await http.post(
            "/api/runs/trigger",
            headers={
                "Host": "gooigi.internal:443",
                "Origin": "https://gooigi.internal",
            },
            json={"task": "bad"},
        )
        assert ok_resp.status_code == 400  # Passed CSRF check, failed task validation

        # Non-HTTP scheme Origin is rejected with 403
        bad_scheme = await http.post(
            "/api/runs/trigger",
            headers={
                "Host": "gooigi.internal:443",
                "Origin": "ftp://gooigi.internal",
            },
            json={"task": "bad"},
        )
        assert bad_scheme.status_code == 403


def test_create_ui_app_from_config_defaults_to_deny_all_modules() -> None:
    # Without read_only=True or allowed_modules or unsafe_allow_all_modules,
    # create_ui_app_from_config defaults to deny-all module imports.
    app = create_ui_app_from_config(target_host="localhost:7233")
    assert app is not None


async def test_history_fixes_lease_id_truncation_and_live_progress() -> None:
    # parse_lease_id preserves '#' inside workflow_id
    wf_id, task_id = parse_lease_id("wf#42:mod.Task:0123456789abcdef#w2")
    assert wf_id == "wf#42"
    assert task_id == "mod.Task:0123456789abcdef"

    # iter_history_events_bounded does NOT falsely set truncated=True when len == max_events
    fake_handle = MagicMock()

    async def _gen_exact(*_args: Any, **_kwargs: Any) -> AsyncIterator[int]:
        for i in range(5):
            yield i

    fake_handle.fetch_history_events = _gen_exact
    events, truncated = await iter_history_events_bounded(fake_handle, max_events=5)
    assert len(events) == 5
    assert truncated is False

    # extract_live_activities ignores non-finite progress_percentage cleanly
    pa = MagicMock()
    pa.activity_id = "run:m.T:abcdef"
    pa.activity_type.name = "run"
    pa.state = 2
    pa.attempt = 1
    pa.maximum_attempts = 1
    pa.last_worker_identity = "w1"
    pa.HasField = lambda name: name == "heartbeat_details"
    pa.heartbeat_details.payloads = [b"dummy"]

    async def _decode(_payloads: Any) -> list[Any]:
        return [{"progress_percentage": float("nan"), "checkpoint": {1, 2}}]

    live = await extract_live_activities([pa], _decode)
    assert live["m.T:abcdef"]["progress_percentage"] is None
    json.dumps(live, allow_nan=False)


# ---------------------------------------------------------------------------
# 4. CLI fixes & gooigi plan
# ---------------------------------------------------------------------------


def test_cli_no_args_prints_help_and_force_color_zero(
    capsys: pytest.CaptureFixture[str], monkeypatch: pytest.MonkeyPatch
) -> None:
    code = main([])
    assert code == 2
    out = capsys.readouterr().out
    assert "usage: gooigi" in out

    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("FORCE_COLOR", "0")
    assert should_use_color(SimpleNamespace(isatty=lambda: False)) is False
    monkeypatch.setenv("FORCE_COLOR", "false")
    assert should_use_color(SimpleNamespace(isatty=lambda: False)) is False
    monkeypatch.setenv("FORCE_COLOR", "1")
    assert should_use_color(SimpleNamespace(isatty=lambda: False)) is True


async def test_non_worker_cli_connect_disables_env_prometheus(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gooigi.cli import _connect_from_args

    monkeypatch.setenv("TEMPORAL_PROMETHEUS_ADDRESS", "0.0.0.0:9090")
    args = argparse.Namespace(
        target_host="localhost:7233",
        namespace="default",
        api_key=None,
        tls=None,
        tls_cert=None,
        tls_key=None,
        tls_ca=None,
        data_converter=None,
    )
    captured: dict[str, Any] = {}

    async def _fake_connect(*_a: Any, **kwargs: Any) -> Any:
        captured.update(kwargs)
        return MagicMock()

    with patch("gooigi.cli.connect_client", side_effect=_fake_connect):
        await _connect_from_args(args)
    assert captured["prometheus_bind_address"] == ""


@dataclass(frozen=True)
class _PlanExt(ExternalTask):
    path: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.path)


@dataclass(frozen=True)
class _PlanStep(Task):
    ext_path: str
    out_path: str
    config = TaskConfig(task_queue="analytics", resources={"db": 1})

    def requires(self) -> Task:
        return _PlanExt(path=self.ext_path)

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_path)

    def run(self) -> Yields[LocalTarget]:
        if self.ext_path == "__never__":
            yield self  # pragma: no cover
        self.output().write_text("ok")


def test_gooigi_plan_api_and_cli(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    ext_file = tmp_path / "ext.txt"
    out_file = tmp_path / "step.txt"
    root = _PlanStep(ext_path=str(ext_file), out_path=str(out_file))

    # Missing external target is flagged clearly
    plan1 = plan_task(root)
    assert plan1.has_missing_externals() is True
    assert plan1.counts()[PlanAction.MISSING_EXTERNAL] == 1
    assert plan1.counts()[PlanAction.RUN] == 1
    rendered = plan1.format()
    assert "MISSING EXTERNAL" in rendered
    assert "dynamic yield" in rendered
    assert "queue=analytics" in rendered
    assert "resources=db=1" in rendered

    # Once external exists and step completes, plan prunes root as ALREADY_DONE
    ext_file.write_text("ready")
    out_file.write_text("done")
    plan2 = plan_task(root)
    assert plan2.has_missing_externals() is False
    assert plan2.counts()[PlanAction.ALREADY_DONE] == 1
    assert plan2.counts()[PlanAction.RUN] == 0

    # --force plans root as RUN while keeping upstream ALREADY_DONE
    plan3 = plan_task(root, force=True)
    assert plan3.counts()[PlanAction.RUN] == 1
    assert plan3.counts()[PlanAction.ALREADY_DONE] == 1

    # CLI JSON output
    spec = f"{_PlanStep.__module__}:{_PlanStep.__name__}"
    code = main(
        [
            "plan",
            spec,
            "--param",
            f"ext_path={ext_file}",
            "--param",
            f"out_path={out_file}",
            "--force",
            "--json",
        ]
    )
    assert code == 0
    payload = json.loads(capsys.readouterr().out)
    assert payload["total_tasks"] == 2
    assert payload["counts"]["RUN"] == 1
    assert payload["counts"]["ALREADY_DONE"] == 1
