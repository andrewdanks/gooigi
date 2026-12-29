"""Tests for BackfillWorkflow, RunOptions, operational CLI, and P0/P1/P2 fixes."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from datetime import date
import inspect
import json
from pathlib import Path
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch

import httpx
import pytest
from temporalio.testing import WorkflowEnvironment

from gooigi import (
    LocalTarget,
    RunOptions,
    Task,
    create_worker,
    ensure_resource_manager,
    run_backfill,
    run_task,
    start_backfill_workflow,
)
from gooigi._cli_ops import (
    build_runs_parser,
    build_schedules_parser,
    run_runs_cli,
    run_schedules_cli,
)
from gooigi.backfill import BackfillWorkflow
from gooigi.cli import _add_connection_args, main
from gooigi.resources import ResourceManagerWorkflow
from gooigi.spec import TaskSpec
from gooigi.ui import create_ui_app, create_ui_app_from_config, run_ui_server
from gooigi.ui.history import _detect_digest_length, reconstruct_snapshot_from_history
from gooigi.ui.introspect import _classify_type


@dataclass(frozen=True)
class _BfPartitionTask(Task):
    day: date
    work_dir: str
    fail_on: str | None = None

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/part_{self.day.isoformat()}.txt")

    def run(self) -> None:
        if self.fail_on and self.day.isoformat() == self.fail_on:
            raise RuntimeError(f"boom:{self.fail_on}")
        self.output().write_text(self.day.isoformat())


def test_ui_public_wrappers_accept_data_converter() -> None:
    """Prevent CLI/UI signature drift (P0 fix)."""
    assert "data_converter" in inspect.signature(run_ui_server).parameters
    assert "data_converter" in inspect.signature(create_ui_app_from_config).parameters


def test_task_spec_from_dict_current_legacy_and_validation() -> None:
    assert TaskSpec.from_dict("not-a-dict") is None
    assert TaskSpec.from_dict({"module": "m"}) is None

    current = TaskSpec.from_dict(
        {
            "module": "pkg.mod",
            "class_name": "MyTask",
            "params": {"a": 1},
            "config": {
                "task_queue": "gpu",
                "resources": {"gpu": 2, "bad": True},
                "max_attempts": 3,
                "timeout_seconds": True,
            },
            "insignificant_params": ["debug"],
        }
    )
    assert current is not None
    assert current.config.task_queue == "gpu"
    assert dict(current.config.resources) == {"gpu": 2}
    assert current.config.max_attempts == 3
    assert current.config.timeout_seconds is None
    assert current.insignificant_params == ["debug"]

    legacy = TaskSpec.from_dict(
        {
            "module": "pkg.mod",
            "class_name": "Legacy",
            "task_queue": "io",
            "resources": {"db": 1},
        }
    )
    assert legacy is not None
    assert legacy.config.task_queue == "io"
    assert dict(legacy.config.resources) == {"db": 1}


def test_introspect_classify_type_handles_complex_string_annotations() -> None:
    assert _classify_type("Optional[int]") == ("int", "Optional[int]", True, None)
    assert _classify_type("typing.Optional[str]") == (
        "str",
        "typing.Optional[str]",
        True,
        None,
    )
    assert _classify_type("list[str] | None") == (
        "json",
        "list[str] | None",
        True,
        None,
    )
    assert _classify_type("int | str") == ("json", "int | str", False, None)


def test_detect_digest_length_and_history_reconstruction_no_duplicates() -> None:
    assert _detect_digest_length("pkg.T:0123456789ab") == 12
    assert _detect_digest_length("pkg.T:0123456789abcdef") == 16
    assert _detect_digest_length("invalid") is None


async def test_history_reconstruction_batches_decodes_and_preserves_12_char_ids() -> (
    None
):
    spec = TaskSpec(module="pkg.mod", class_name="OldTask", params={"x": 1})
    tid12 = spec.task_id(digest_length=12)

    class _FakeAttr:
        def __init__(self, **kwargs: Any) -> None:
            for k, v in kwargs.items():
                setattr(self, k, v)

        def HasField(self, name: str) -> bool:
            return getattr(self, name, None) is not None

    class _FakeEvent:
        def __init__(self, event_id: int, oneof: str, attr: Any) -> None:
            self.event_id = event_id
            self._oneof = oneof
            setattr(self, oneof, attr)

        def WhichOneof(self, _name: str) -> str:
            return self._oneof

        def HasField(self, name: str) -> bool:
            return getattr(self, name, None) is not None

    start_payload = object()
    comp_payload = object()
    events = [
        _FakeEvent(
            1,
            "workflow_execution_started_event_attributes",
            _FakeAttr(input=_FakeAttr(payloads=[start_payload])),
        ),
        _FakeEvent(
            2,
            "activity_task_scheduled_event_attributes",
            _FakeAttr(
                activity_id=f"run:{tid12}",
                activity_type=_FakeAttr(name="run"),
                task_queue=_FakeAttr(name="default"),
                input=_FakeAttr(payloads=[start_payload]),
            ),
        ),
        _FakeEvent(
            3,
            "workflow_execution_completed_event_attributes",
            _FakeAttr(result=_FakeAttr(payloads=[comp_payload])),
        ),
    ]

    async def _fake_history(*_args: Any, **_kwargs: Any) -> Any:
        for ev in events:
            yield ev

    fake_handle = MagicMock()
    fake_handle.fetch_history_events = _fake_history

    decode_calls: list[int] = []

    async def _fake_decode(payloads: list[Any]) -> list[Any]:
        decode_calls.append(len(payloads))
        out: list[Any] = []
        for p in payloads:
            if p is start_payload:
                out.append(
                    {
                        "root": {
                            "module": "pkg.mod",
                            "class_name": "OldTask",
                            "params": {"x": 1},
                        }
                    }
                )
            else:
                out.append(
                    {
                        "root_task_id": tid12,
                        "outcomes": {
                            tid12: {
                                "task_id": tid12,
                                "status": "SUCCEEDED",
                                "error": None,
                            }
                        },
                    }
                )
        return out

    snap, truncated = await reconstruct_snapshot_from_history(
        fake_handle, "default", _fake_decode
    )
    assert truncated is False
    # All 3 payloads decoded in a single batched call instead of 3 sequential calls.
    assert decode_calls == [3]
    # No duplicate 16-char vs 12-char nodes!
    assert list(snap.nodes.keys()) == [tid12]
    assert snap.nodes[tid12].status.value == "SUCCEEDED"


async def test_ui_body_size_limit_and_remove_capacity_forwarding() -> None:
    fake_client = MagicMock()
    fake_client.namespace = "default"
    app = create_ui_app(fake_client)
    inspector = app.state.inspector
    inspector.update_resource_capacity = AsyncMock()

    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app), base_url="http://localhost"
    ) as client:
        # Oversized body -> 413
        huge = json.dumps({"task": "a:B", "params": {"pad": "x" * 1_100_000}})
        resp = await client.post(
            "/api/runs/trigger",
            content=huge,
            headers={
                "Content-Type": "application/json",
                "X-Gooigi-Request": "1",
            },
        )
        assert resp.status_code == 413

        # Capacity update with remove list
        resp2 = await client.post(
            "/api/resources/capacity?workflow_id=resource-manager",
            json={"capacity": {"db": 3}, "remove": ["old_pool"]},
            headers={"X-Gooigi-Request": "1"},
        )
        assert resp2.status_code == 200
        inspector.update_resource_capacity.assert_awaited_once_with(
            "resource-manager", {"db": 3}, remove=["old_pool"]
        )


async def test_durable_backfill_workflow_and_run_options(tmp_path: Path) -> None:
    days = [date(2026, 2, 1), date(2026, 2, 2), date(2026, 2, 3)]
    tasks = [
        _BfPartitionTask(day=d, work_dir=str(tmp_path), fail_on="2026-02-02")
        for d in days
    ]
    opts = RunOptions(
        task_queue="bf-q", fail_workflow_on_task_error=False, max_attempts=1
    )

    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue="bf-q"),
    ):
        # Single run with RunOptions
        s_one = await run_task(
            env.client,
            _BfPartitionTask(day=date(2026, 2, 10), work_dir=str(tmp_path)),
            options=opts,
        )
        assert s_one.succeeded()

        # Durable BackfillWorkflow with partial failure isolation
        handle = await start_backfill_workflow(
            env.client,
            tasks,
            options=opts,
            max_concurrency=2,
            workflow_id="test-bf-1",
        )
        result = await handle.result()
        assert result.total == 3
        assert result.completed == 3
        assert result.succeeded == 2
        assert result.failed == 1
        assert len(result.failed_task_ids) == 1
        assert (tmp_path / "part_2026-02-01.txt").read_text() == "2026-02-01"
        assert (tmp_path / "part_2026-02-03.txt").read_text() == "2026-02-03"

        queried = await handle.query(BackfillWorkflow.get_status)
        assert queried.completed == 3

        # run_backfill(...) runs durable BackfillWorkflow and returns dict[str, ExecutionSummary]
        summaries = await run_backfill(
            env.client,
            [_BfPartitionTask(day=date(2026, 2, 4), work_dir=str(tmp_path))],
            options=opts,
        )
        assert len(summaries) == 1
        assert next(iter(summaries.values())).succeeded()


def test_cli_backfill_durable_local(tmp_path: Path) -> None:
    code = main(
        [
            "backfill",
            f"{_BfPartitionTask.__module__}:{_BfPartitionTask.__name__}",
            "--local",
            "--date-param",
            "day",
            "--start",
            "2026-03-01",
            "--end",
            "2026-03-02",
            "--param",
            f"work_dir={tmp_path}",
        ]
    )
    assert code == 0
    assert (tmp_path / "part_2026-03-01.txt").read_text() == "2026-03-01"
    assert (tmp_path / "part_2026-03-02.txt").read_text() == "2026-03-02"


async def test_resource_manager_remove_capacity_and_can_stress() -> None:
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue="rm-stress"),
    ):
        rm_handle = await ensure_resource_manager(
            env.client,
            {"db": 2, "temp": 1},
            workflow_id="rm-stress-1",
            task_queue="rm-stress",
            continue_as_new_threshold=6,
            lease_ttl_seconds=60.0,
        )

        # Remove a resource pool cleanly.
        await rm_handle.signal(ResourceManagerWorkflow.remove_capacity, ["temp"])

        # Stress concurrent try_acquire/release across multiple Continue-As-New rotations.
        async def _worker_cycle(idx: int) -> None:
            lease_id = f"wf-{idx}:00000000-0000-0000-0000-000000000001:pkg.T:abc#w0"
            res = await rm_handle.execute_update(
                ResourceManagerWorkflow.try_acquire, args=[lease_id, {"db": 1}]
            )
            while not res["acquired"]:
                await asyncio.sleep(0.05)
                res = await rm_handle.query(
                    ResourceManagerWorkflow.check_lease, args=[lease_id]
                )
            await asyncio.sleep(0.02)
            await rm_handle.signal(ResourceManagerWorkflow.release, lease_id)

        await asyncio.gather(*(_worker_cycle(i) for i in range(8)))
        state = await rm_handle.query(ResourceManagerWorkflow.get_state)
        assert "temp" not in state.capacity
        assert state.capacity["db"] == 2
        assert state.leases == {}


async def test_operational_cli_runs_and_schedules(
    capsys: pytest.CaptureFixture[str],
) -> None:
    runs_parser = build_runs_parser(_add_connection_args)
    sched_parser = build_schedules_parser(_add_connection_args)

    fake_client = MagicMock()
    fake_inspector = MagicMock()
    fake_inspector.list_runs = AsyncMock(
        return_value=[
            {
                "workflow_id": "wf-1",
                "status": "COMPLETED",
                "task_queue": "default",
                "summary": "DailyReport(date='2026-01-01')",
            }
        ]
    )
    fake_inspector.get_run_detail = AsyncMock(
        return_value={
            "workflow_id": "wf-1",
            "run_id": "r-1",
            "status": "COMPLETED",
            "task_queue": "default",
            "summary": "DailyReport",
            "summary_text": "✓ Gooigi Run · SUCCEEDED",
            "snapshot_error": None,
        }
    )
    fake_inspector.cancel_run = AsyncMock()
    fake_inspector.rerun_run = AsyncMock(
        return_value={
            "workflow_id": "wf-2",
            "task_queue": "default",
            "summary": "DailyReport",
        }
    )

    with patch("gooigi._cli_ops.GooigiInspector", return_value=fake_inspector):
        assert await run_runs_cli(runs_parser.parse_args(["list"]), fake_client) == 0
        assert "wf-1" in capsys.readouterr().out

        assert (
            await run_runs_cli(runs_parser.parse_args(["inspect", "wf-1"]), fake_client)
            == 0
        )
        assert "Gooigi Run · SUCCEEDED" in capsys.readouterr().out

        assert (
            await run_runs_cli(runs_parser.parse_args(["cancel", "wf-1"]), fake_client)
            == 0
        )
        fake_inspector.cancel_run.assert_awaited_once_with("wf-1", run_id=None)

        assert (
            await run_runs_cli(
                runs_parser.parse_args(
                    ["rerun", "wf-1", "--params", '{"date":"2026-01-02"}']
                ),
                fake_client,
            )
            == 0
        )
        assert fake_inspector.rerun_run.await_args is not None
        assert fake_inspector.rerun_run.await_args.kwargs["params_override"] == {
            "date": "2026-01-02"
        }

    # Schedules CLI
    fake_entry = MagicMock()
    fake_entry.id = "sched-1"
    fake_entry.schedule.state.paused = True
    fake_entry.schedule.state.note = "maintenance"

    async def _fake_list_scheds() -> Any:
        async def _gen() -> Any:
            yield fake_entry

        return _gen()

    from temporalio.client import Schedule, ScheduleActionStartWorkflow, ScheduleSpec

    fake_handle = MagicMock()
    fake_desc = MagicMock()
    fake_desc.schedule = Schedule(
        action=ScheduleActionStartWorkflow(
            "DAGWorkflow", id="sched-1", task_queue="default"
        ),
        spec=ScheduleSpec(cron_expressions=["0 * * * *"]),
    )
    fake_handle.describe = AsyncMock(return_value=fake_desc)
    fake_handle.pause = AsyncMock()
    fake_handle.unpause = AsyncMock()
    fake_handle.trigger = AsyncMock()
    fake_handle.delete = AsyncMock()
    fake_client.list_schedules = _fake_list_scheds
    fake_client.get_schedule_handle = MagicMock(return_value=fake_handle)

    assert await run_schedules_cli(sched_parser.parse_args(["list"]), fake_client) == 0
    out = capsys.readouterr().out
    assert "PAUSED" in out
    assert "sched-1" in out

    assert (
        await run_schedules_cli(
            sched_parser.parse_args(["pause", "sched-1", "--note", "brb"]),
            fake_client,
        )
        == 0
    )
    fake_handle.pause.assert_awaited_once_with(note="brb")
    assert (
        await run_schedules_cli(
            sched_parser.parse_args(["unpause", "sched-1"]), fake_client
        )
        == 0
    )
    fake_handle.unpause.assert_awaited_once()
    assert (
        await run_schedules_cli(
            sched_parser.parse_args(["trigger", "sched-1"]), fake_client
        )
        == 0
    )
    fake_handle.trigger.assert_awaited_once()
    assert (
        await run_schedules_cli(
            sched_parser.parse_args(["delete", "sched-1"]), fake_client
        )
        == 0
    )
    fake_handle.delete.assert_awaited_once()


# ---------------------------------------------------------------------------
# New tests: lifecycle hooks, force rerun, timezone, sub-daily, backfills CLI
# ---------------------------------------------------------------------------

_HOOK_LOG: list[str] = []


@dataclass(frozen=True)
class _HookedOkTask(Task):
    out_file: str
    hook_raises: bool = False

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def before_run(self) -> None:
        _HOOK_LOG.append("before")
        if self.hook_raises:
            raise RuntimeError("hook-before-boom")

    def after_run(self) -> None:
        _HOOK_LOG.append("after")
        if self.hook_raises:
            raise RuntimeError("hook-after-boom")

    def run(self) -> None:
        _HOOK_LOG.append("run")
        self.output().write_text("ok")


@dataclass(frozen=True)
class _HookedFailTask(Task):
    def on_failure(self, error: BaseException) -> None:
        _HOOK_LOG.append(f"fail:{type(error).__name__}")
        raise RuntimeError("hook-fail-boom")

    def run(self) -> None:
        _HOOK_LOG.append("run-fail")
        raise ValueError("primary-error")


@dataclass(frozen=True)
class _ForceCounterTask(Task):
    out_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        p = Path(self.out_file)
        count = int(p.read_text()) if p.exists() else 0
        self.output().write_text(str(count + 1))


@dataclass(frozen=True)
class _HourlyTask(Task):
    slot: str
    work_dir: str

    def output(self) -> LocalTarget:
        safe = self.slot.replace(":", "-")
        return LocalTarget(f"{self.work_dir}/hr_{safe}.txt")

    def run(self) -> None:
        self.output().write_text(self.slot)


async def test_task_lifecycle_hooks_and_error_isolation(tmp_path: Path) -> None:
    _HOOK_LOG.clear()
    queue = "hooks-q"
    opts = RunOptions(task_queue=queue, fail_workflow_on_task_error=False)
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue=queue),
    ):
        ok_res = await run_task(
            env.client,
            _HookedOkTask(out_file=str(tmp_path / "h1.txt"), hook_raises=True),
            options=opts,
        )
        assert ok_res.succeeded()
        assert _HOOK_LOG == ["before", "run", "after"]

        _HOOK_LOG.clear()
        fail_res = await run_task(env.client, _HookedFailTask(), options=opts)
        assert fail_res.has_failures()
        assert _HOOK_LOG == ["run-fail", "fail:ValueError"]
        errors = [o.error for o in fail_res.outcomes.values() if o.error]
        assert any("primary-error" in e for e in errors)


async def test_force_rerun_bypasses_complete_pruning(tmp_path: Path) -> None:
    out = tmp_path / "counter.txt"
    task = _ForceCounterTask(out_file=str(out))
    queue = "force-q"
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue=queue),
    ):
        s1 = await run_task(env.client, task, options=RunOptions(task_queue=queue))
        assert s1.succeeded()
        assert out.read_text() == "1"

        # Normal re-run prunes as ALREADY_DONE
        s2 = await run_task(env.client, task, options=RunOptions(task_queue=queue))
        assert s2.succeeded()
        assert out.read_text() == "1"

        # force=True bypasses pruning and re-executes run()
        s3 = await run_task(
            env.client, task, options=RunOptions(task_queue=queue, force=True)
        )
        assert s3.succeeded()
        assert out.read_text() == "2"


def test_subdaily_backfill_partitions_and_timezone_parser(tmp_path: Path) -> None:
    from gooigi.cli import build_schedule_parser

    sched_args = build_schedule_parser().parse_args(
        [
            "my_mod:MyTask",
            "--schedule-id",
            "s-tz",
            "--cron",
            "0 6 * * *",
            "--timezone",
            "America/Los_Angeles",
            "--force",
        ]
    )
    assert sched_args.timezone == "America/Los_Angeles"
    assert sched_args.force is True

    code = main(
        [
            "backfill",
            f"{_HourlyTask.__module__}:{_HourlyTask.__name__}",
            "--local",
            "--date-param",
            "slot",
            "--start",
            "2026-01-01T00:00:00Z",
            "--end",
            "2026-01-01T12:00:00Z",
            "--step-hours",
            "6",
            "--param",
            f"work_dir={tmp_path}",
        ]
    )
    assert code == 0
    files = sorted(p.name for p in tmp_path.glob("hr_*.txt"))
    assert len(files) == 3


async def test_backfill_workflow_deduplicates_duplicate_tasks(tmp_path: Path) -> None:
    dup_task = _BfPartitionTask(day=date(2026, 4, 1), work_dir=str(tmp_path))
    queue = "bf-dedup-q"
    async with (
        await WorkflowEnvironment.start_local() as env,
        create_worker(env.client, task_queue=queue),
    ):
        handle = await start_backfill_workflow(
            env.client,
            [dup_task, dup_task],
            options=RunOptions(task_queue=queue, fail_workflow_on_task_error=False),
            deduplicate=True,
        )
        status = await handle.result()
        assert status.total == 1
        assert status.completed == 1
        assert status.succeeded == 1


async def test_schedule_task_passes_time_zone_name() -> None:
    from gooigi import schedule_task

    fake_client = MagicMock()
    fake_client.namespace = "default"
    fake_client.create_schedule = AsyncMock(return_value=MagicMock())

    await schedule_task(
        fake_client,
        _ForceCounterTask(out_file="/tmp/unused"),
        schedule_id="tz-sched",
        cron_expressions=["0 6 * * *"],
        time_zone_name="America/Los_Angeles",
        options=RunOptions(task_queue="default"),
    )
    assert fake_client.create_schedule.await_args is not None
    created_schedule = fake_client.create_schedule.await_args.args[1]
    assert created_schedule.spec.time_zone_name == "America/Los_Angeles"


async def test_cli_backfills_list_inspect_cancel(
    capsys: pytest.CaptureFixture[str],
) -> None:
    from gooigi._cli_ops import build_backfills_parser, run_backfills_cli
    from gooigi.backfill import BackfillStatus

    parser = build_backfills_parser(_add_connection_args)
    fake_client = MagicMock()
    fake_wf = MagicMock()
    fake_wf.id = "bf-1"
    fake_wf.run_id = "r-1"
    fake_wf.status.name = "RUNNING"
    fake_wf.task_queue = "default"
    fake_wf.start_time = None

    async def _fake_list(*_args: Any, **_kwargs: Any) -> Any:
        yield fake_wf

    fake_client.list_workflows = _fake_list
    assert await run_backfills_cli(parser.parse_args(["list"]), fake_client) == 0
    assert "bf-1" in capsys.readouterr().out

    fake_handle = MagicMock()
    fake_desc = MagicMock()
    fake_desc.id = "bf-1"
    fake_desc.run_id = "r-1"
    fake_desc.workflow_type = "BackfillWorkflow"
    fake_desc.status.name = "RUNNING"
    fake_desc.task_queue = "default"
    fake_handle.describe = AsyncMock(return_value=fake_desc)
    fake_handle.query = AsyncMock(
        return_value=BackfillStatus(
            total=5, completed=2, succeeded=2, running=2, pending=1
        )
    )
    fake_handle.cancel = AsyncMock()
    fake_client.get_workflow_handle = MagicMock(return_value=fake_handle)

    assert (
        await run_backfills_cli(parser.parse_args(["inspect", "bf-1"]), fake_client)
        == 0
    )
    assert "2/5" in capsys.readouterr().out

    assert (
        await run_backfills_cli(parser.parse_args(["cancel", "bf-1"]), fake_client) == 0
    )
    fake_handle.cancel.assert_awaited_once()
