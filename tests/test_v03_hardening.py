"""Tests for v0.3.x hardening: P0 fixes, hooks/context, selective force, testing runner, and UI ops."""

from __future__ import annotations

from dataclasses import dataclass
from datetime import date
from enum import IntEnum, StrEnum
import io
import logging
from pathlib import Path
from typing import Annotated, Any, Literal
from unittest.mock import MagicMock, patch
import uuid

import httpx
import pytest
from temporalio.testing import WorkflowEnvironment

import gooigi
from gooigi import (
    ExternalTask,
    FsspecTarget,
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    TaskContext,
    TaskStatus,
    WrapperTask,
    Yields,
    arun_local,
    create_worker,
    ensure_resource_manager,
    run_backfill,
    run_local,
    run_task,
    schedule_task,
    start_backfill_workflow,
)
from gooigi.cli import (
    build_backfill_parser,
    build_parser,
    build_schedule_parser,
)
from gooigi.codec import decode_param, encode_param
from gooigi.spec import TaskSpec
from gooigi.ui import create_ui_app
from gooigi.ui.app import _resolve_trusted_hosts
from gooigi.ui.introspect import inspect_task_spec
from gooigi.workflow import DAGRunInput, DAGWorkflow

# ---------------------------------------------------------------------------
# 1. FsspecTarget text-mode abort + cache invalidation & LocalTarget umask
# ---------------------------------------------------------------------------


class _FakeDiscardableRaw(io.BytesIO):
    def __init__(self) -> None:
        super().__init__()
        self.discarded = False
        self.committed = False

    def discard(self) -> None:
        self.discarded = True
        super().close()

    def close(self) -> None:
        if not self.discarded:
            self.committed = True
        super().close()


def test_fsspec_target_text_mode_abort_discards_without_commit() -> None:
    raw_stream = _FakeDiscardableRaw()
    text_stream = io.TextIOWrapper(raw_stream, encoding="utf-8")

    fake_fs = MagicMock()
    fake_fs.protocol = "s3"
    fake_fs.open = MagicMock(return_value=text_stream)
    fake_fs.exists = MagicMock(return_value=True)
    fake_fs.invalidate_cache = MagicMock()

    target = FsspecTarget("s3://my-bucket/report.txt")

    def _write_and_fail() -> None:
        with target.open("w", encoding="utf-8") as fh:
            fh.write("partial corrupt content")
            raise RuntimeError("mid-write boom")

    with patch.object(
        FsspecTarget, "_fs_and_path", return_value=(fake_fs, "my-bucket/report.txt")
    ):
        with pytest.raises(RuntimeError, match="mid-write boom"):
            _write_and_fail()

        assert raw_stream.discarded is True
        assert raw_stream.committed is False

        assert target.exists() is True
        fake_fs.invalidate_cache.assert_called_once_with("my-bucket/report.txt")


def test_local_target_respects_process_umask_not_0600(tmp_path: Path) -> None:
    from gooigi.task import _DEFAULT_FILE_MODE

    out = tmp_path / "shared.txt"
    LocalTarget(str(out)).write_text("hello")
    mode = out.stat().st_mode & 0o777
    assert mode == _DEFAULT_FILE_MODE

    out2 = tmp_path / "shared2.txt"
    with LocalTarget(str(out2)).open("w") as fh:
        fh.write("world")
    assert (out2.stat().st_mode & 0o777) == _DEFAULT_FILE_MODE


# ---------------------------------------------------------------------------
# 2. WrapperTask wrapping async complete() / async Target
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _AsyncTarget(gooigi.Target):
    path: str

    async def exists(self) -> bool:
        return Path(self.path).exists()


@dataclass(frozen=True)
class _AsyncChildTask(Task):
    out_file: str

    def output(self) -> _AsyncTarget:
        return _AsyncTarget(self.out_file)

    async def run(self) -> None:
        Path(self.out_file).write_text("async-ok")


@dataclass(frozen=True)
class _WrapperOfAsyncChild(WrapperTask):
    out_file: str

    def requires(self) -> list[Task]:
        return [_AsyncChildTask(out_file=self.out_file)]


async def test_wrapper_task_with_async_target_child(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    out = tmp_path / "async_child.txt"
    wrapper = _WrapperOfAsyncChild(out_file=str(out))

    # Works in-process
    s_local = await arun_local(wrapper)
    assert s_local.succeeded()
    assert out.read_text() == "async-ok"
    s_local_2 = await arun_local(wrapper)
    assert (
        s_local_2.outcomes[TaskSpec.from_task(wrapper).task_id()].status
        == TaskStatus.ALREADY_DONE
    )

    # Works on Temporal too
    out2 = tmp_path / "async_child_temporal.txt"
    wrapper2 = _WrapperOfAsyncChild(out_file=str(out2))
    queue = f"wrap-async-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        s1 = await run_task(
            temporal_env.client, wrapper2, options=RunOptions(task_queue=queue)
        )
        assert s1.succeeded()
        assert out2.read_text() == "async-ok"
        s2 = await run_task(
            temporal_env.client, wrapper2, options=RunOptions(task_queue=queue)
        )
        assert (
            s2.outcomes[TaskSpec.from_task(wrapper2).task_id()].status
            == TaskStatus.ALREADY_DONE
        )


# ---------------------------------------------------------------------------
# 3. Codec corner cases: dict[IntEnum], Literal[Enum], Annotated, TypeAliasType
# ---------------------------------------------------------------------------


class _NumPrio(IntEnum):
    LOW = 1
    HIGH = 2


class _Mode(StrEnum):
    FAST = "fast"
    SAFE = "safe"


type _DateAlias = date


@dataclass(frozen=True)
class _CodecEdgeTask(Task):
    weights: dict[_NumPrio, float]
    mode: Literal[_Mode.FAST, _Mode.SAFE]
    day: Annotated[_DateAlias, "partition-date"]


def test_codec_intenum_dict_literal_enum_annotated_and_type_alias(
    caplog: pytest.LogCaptureFixture,
) -> None:
    task = _CodecEdgeTask(
        weights={_NumPrio.LOW: 0.25, _NumPrio.HIGH: 0.75},
        mode=_Mode.SAFE,
        day=date(2026, 5, 1),
    )
    spec = TaskSpec.from_task(task)
    assert spec.params == {
        "weights": {"1": 0.25, "2": 0.75},
        "mode": "safe",
        "day": "2026-05-01",
    }

    reconstructed = spec.instantiate()
    assert reconstructed == task
    assert isinstance(reconstructed, _CodecEdgeTask)
    assert reconstructed.weights == {_NumPrio.LOW: 0.25, _NumPrio.HIGH: 0.75}
    assert reconstructed.mode is _Mode.SAFE
    assert reconstructed.day == date(2026, 5, 1)

    # Also verify UI introspection unwraps Annotated + TypeAliasType to date input!
    info = inspect_task_spec(f"{_CodecEdgeTask.__module__}:{_CodecEdgeTask.__name__}")
    by_name = {f["name"]: f for f in info["fields"]}
    assert by_name["day"]["input_type"] == "date"

    # Direct codec helpers
    assert encode_param(3, Annotated[float, "ratio"]) == 3.0
    assert decode_param("fast", Literal[_Mode.FAST]) is _Mode.FAST

    # Broken forward ref logs a WARNING instead of silently logging DEBUG only
    class _BrokenHintTask(Task):
        x: "NonExistentForwardType"  # type: ignore[name-defined]  # noqa: F821, UP037

    with caplog.at_level(logging.WARNING, logger="gooigi.codec"):
        from gooigi.codec import _safe_type_hints

        assert _safe_type_hints(_BrokenHintTask) == {}
    assert any("Failed to resolve type hints" in r.message for r in caplog.records)


# ---------------------------------------------------------------------------
# 4. Selective force vs force_upstream + ExternalTask protection
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _ExtDrop(ExternalTask):
    path: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.path)


@dataclass(frozen=True)
class _UpstreamCounter(Task):
    ext_path: str
    out_path: str

    def requires(self) -> Task:
        return _ExtDrop(path=self.ext_path)

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_path)

    def run(self) -> None:
        p = Path(self.out_path)
        n = int(p.read_text()) if p.exists() else 0
        self.output().write_text(str(n + 1))


@dataclass(frozen=True)
class _DownstreamCounter(Task):
    ext_path: str
    up_path: str
    out_path: str

    def requires(self) -> Task:
        return _UpstreamCounter(ext_path=self.ext_path, out_path=self.up_path)

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_path)

    def run(self) -> None:
        p = Path(self.out_path)
        n = int(p.read_text()) if p.exists() else 0
        self.output().write_text(str(n + 1))


async def test_selective_force_and_external_task_protection(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    ext = tmp_path / "external.txt"
    ext.write_text("from-outside")
    up = tmp_path / "up.txt"
    down = tmp_path / "down.txt"
    root = _DownstreamCounter(ext_path=str(ext), up_path=str(up), out_path=str(down))

    # First run (in-process)
    s1 = await arun_local(root)
    assert s1.succeeded()
    assert up.read_text() == "1"
    assert down.read_text() == "1"

    # force=True (root only): downstream re-runs, upstream stays 1, ExternalTask untouched
    s2 = await arun_local(root, force=True)
    assert s2.succeeded()
    assert up.read_text() == "1"
    assert down.read_text() == "2"

    # force_upstream=True: both downstream & upstream re-run, ExternalTask still succeeds!
    s3 = await arun_local(root, force_upstream=True)
    assert s3.succeeded()
    assert up.read_text() == "2"
    assert down.read_text() == "3"

    # Verify identical semantics on Temporal
    queue = f"sel-force-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        t_root = _DownstreamCounter(
            ext_path=str(ext),
            up_path=str(tmp_path / "t_up.txt"),
            out_path=str(tmp_path / "t_down.txt"),
        )
        assert (
            await run_task(
                temporal_env.client, t_root, options=RunOptions(task_queue=queue)
            )
        ).succeeded()
        assert (tmp_path / "t_up.txt").read_text() == "1"
        assert (tmp_path / "t_down.txt").read_text() == "1"

        # Root-only force
        assert (
            await run_task(
                temporal_env.client,
                t_root,
                options=RunOptions(task_queue=queue, force=True),
            )
        ).succeeded()
        assert (tmp_path / "t_up.txt").read_text() == "1"
        assert (tmp_path / "t_down.txt").read_text() == "2"

        # Upstream force does NOT crash ExternalTask!
        assert (
            await run_task(
                temporal_env.client,
                t_root,
                options=RunOptions(task_queue=queue, force_upstream=True),
            )
        ).succeeded()
        assert (tmp_path / "t_up.txt").read_text() == "2"
        assert (tmp_path / "t_down.txt").read_text() == "3"


# ---------------------------------------------------------------------------
# 5. on_retry vs on_failure (final attempt only) + TaskContext
# ---------------------------------------------------------------------------

_EVENTS: dict[str, list[tuple[str, int, int | None, bool]]] = {}


@dataclass(frozen=True)
class _RetryHookTask(Task):
    run_key: str
    out_file: str
    fail_until_attempt: int
    fatal_value_error: bool = False
    config = TaskConfig(
        max_attempts=3,
        retry_initial_interval_seconds=0.05,
        non_retryable_error_types=("ValueError",),
    )

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def _rec(self, kind: str) -> None:
        ctx = self.execution_context()
        assert isinstance(ctx, TaskContext)
        _EVENTS.setdefault(self.run_key, []).append(
            (kind, ctx.attempt, ctx.max_attempts, ctx.is_final_attempt)
        )

    def on_retry(self, error: BaseException) -> None:
        self._rec("retry")

    def on_failure(self, error: BaseException) -> None:
        self._rec("failure")

    def after_run(self) -> None:
        self._rec("after")

    def run(self) -> None:
        ctx = self.execution_context()
        assert ctx is not None
        if self.fatal_value_error:
            raise ValueError("bad-input")
        if ctx.attempt < self.fail_until_attempt:
            raise RuntimeError(f"transient-{ctx.attempt}")
        self.output().write_text(f"ok-on-{ctx.attempt}")


async def test_on_retry_vs_on_failure_and_task_context(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    # Case A: Fails attempts 1 & 2, succeeds on attempt 3 -> on_retry twice, on_failure ZERO times
    key_ok = f"ok-{uuid.uuid4().hex[:8]}"
    task_ok = _RetryHookTask(
        run_key=key_ok, out_file=str(tmp_path / "ok.txt"), fail_until_attempt=3
    )
    assert (await arun_local(task_ok)).succeeded()
    assert _EVENTS[key_ok] == [
        ("retry", 1, 3, False),
        ("retry", 2, 3, False),
        ("after", 3, 3, True),
    ]

    # Case B: Exhausts all 3 attempts -> on_retry on 1 & 2, on_failure ONCE on 3
    key_exhaust = f"ex-{uuid.uuid4().hex[:8]}"
    task_exhaust = _RetryHookTask(
        run_key=key_exhaust, out_file=str(tmp_path / "ex.txt"), fail_until_attempt=99
    )
    assert (await arun_local(task_exhaust)).has_failures()
    assert _EVENTS[key_exhaust] == [
        ("retry", 1, 3, False),
        ("retry", 2, 3, False),
        ("failure", 3, 3, True),
    ]

    # Case C: Non-retryable ValueError -> on_failure ONCE immediately on attempt 1, zero on_retry
    key_nonret = f"nr-{uuid.uuid4().hex[:8]}"
    task_nonret = _RetryHookTask(
        run_key=key_nonret,
        out_file=str(tmp_path / "nr.txt"),
        fail_until_attempt=1,
        fatal_value_error=True,
    )
    assert (await arun_local(task_nonret)).has_failures()
    assert _EVENTS[key_nonret] == [("failure", 1, 3, True)]

    # Verify the exact same behavior inside Temporal workers!
    queue = f"retry-hooks-{uuid.uuid4().hex[:8]}"
    t_key_ok = f"tok-{uuid.uuid4().hex[:8]}"
    t_key_ex = f"tex-{uuid.uuid4().hex[:8]}"
    async with create_worker(temporal_env.client, task_queue=queue):
        s_ok = await run_task(
            temporal_env.client,
            _RetryHookTask(
                run_key=t_key_ok,
                out_file=str(tmp_path / "tok.txt"),
                fail_until_attempt=3,
            ),
            options=RunOptions(task_queue=queue),
        )
        assert s_ok.succeeded()
        assert _EVENTS[t_key_ok] == [
            ("retry", 1, 3, False),
            ("retry", 2, 3, False),
            ("after", 3, 3, True),
        ]

        s_ex = await run_task(
            temporal_env.client,
            _RetryHookTask(
                run_key=t_key_ex,
                out_file=str(tmp_path / "tex.txt"),
                fail_until_attempt=99,
            ),
            options=RunOptions(task_queue=queue, fail_workflow_on_task_error=False),
        )
        assert s_ex.has_failures()
        assert _EVENTS[t_key_ex] == [
            ("retry", 1, 3, False),
            ("retry", 2, 3, False),
            ("failure", 3, 3, True),
        ]


# ---------------------------------------------------------------------------
# 6. gooigi.testing.run_local() (sync) + dynamic yield + checkpoints
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _LocalLeaf(Task):
    name: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/l_{self.name}.txt")

    def run(self) -> None:
        self.output().write_text(self.name)


@dataclass(frozen=True)
class _LocalDynRoot(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dyn_root.txt")

    def run(self) -> Yields[list[LocalTarget]]:
        ctx = self.execution_context()
        assert ctx is not None
        if self.get_last_checkpoint() is None:
            self.set_checkpoint(["a", "b"])
        outs = yield [
            _LocalLeaf(name=n, work_dir=self.work_dir)
            for n in self.get_last_checkpoint()
        ]
        self.output().write_text(",".join(o.read_text() for o in outs))


def test_sync_run_local_dynamic_yield_and_fail_on_error(tmp_path: Path) -> None:
    root = _LocalDynRoot(work_dir=str(tmp_path))
    summary = run_local(root)
    assert summary.succeeded()
    assert root.output().read_text() == "a,b"

    @dataclass(frozen=True)
    class _MissingOutTask(Task):
        path: str

        def output(self) -> LocalTarget:
            return LocalTarget(self.path)

        def run(self) -> None:
            pass  # Forgot to write output -> verify_complete catches it!

    with pytest.raises(RuntimeError, match="IncompleteTargetError"):
        run_local(_MissingOutTask(path=str(tmp_path / "never.txt")), fail_on_error=True)


async def test_run_local_inside_event_loop_raises_helpful_error(tmp_path: Path) -> None:
    with pytest.raises(RuntimeError, match="arun_local"):
        run_local(_LocalLeaf(name="x", work_dir=str(tmp_path)))


# ---------------------------------------------------------------------------
# 7. acquire_resources eliminates redundant get_state query
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _ResTask(Task):
    out_file: str
    config = TaskConfig(resources={"db": 1})

    def output(self) -> LocalTarget:
        return LocalTarget(self.out_file)

    def run(self) -> None:
        self.output().write_text("ok")


async def test_acquire_resources_uses_acquire_with_ttl_without_get_state_query(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"acq-ttl-{run_key}"
    rm_id = f"rm-acq-ttl-{run_key}"

    query_calls = 0
    orig_get_handle = temporal_env.client.get_workflow_handle

    def _wrapped_get_handle(*args: Any, **kwargs: Any) -> Any:
        handle = orig_get_handle(*args, **kwargs)
        orig_query = handle.query

        async def _counting_query(
            query_name: Any, *q_args: Any, **q_kwargs: Any
        ) -> Any:
            nonlocal query_calls
            if query_name == "get_state":
                query_calls += 1
            return await orig_query(query_name, *q_args, **q_kwargs)

        handle.query = _counting_query  # type: ignore[assignment]
        return handle

    async with create_worker(temporal_env.client, task_queue=queue):
        await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 2},
            workflow_id=rm_id,
            task_queue=queue,
            lease_ttl_seconds=120.0,
        )
        with patch.object(
            temporal_env.client, "get_workflow_handle", side_effect=_wrapped_get_handle
        ):
            summary = await run_task(
                temporal_env.client,
                _ResTask(out_file=str(tmp_path / "res.txt")),
                options=RunOptions(task_queue=queue, resource_manager_id=rm_id),
            )
            assert summary.succeeded()
    assert query_calls == 0


# ---------------------------------------------------------------------------
# 8. BackfillWorkflow deduplicate=True re-run & fail_workflow_on_task_error
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _FlakyBfDay(Task):
    day: date
    work_dir: str
    marker_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bf_{self.day.isoformat()}.txt")

    def run(self) -> None:
        if self.day == date(2026, 6, 2) and not Path(self.marker_file).exists():
            raise RuntimeError("day2-down")
        self.output().write_text(self.day.isoformat())


async def test_backfill_deduplicate_rerun_skips_succeeded_and_retries_failed(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"bf-dedup-{run_key}"
    marker = tmp_path / "fixed.flag"
    days = [date(2026, 6, 1), date(2026, 6, 2)]
    tasks = [
        _FlakyBfDay(day=d, work_dir=str(tmp_path), marker_file=str(marker))
        for d in days
    ]
    prefix = f"bf-dedup-child-{run_key}"

    async with create_worker(temporal_env.client, task_queue=queue):
        # Run 1: day 1 succeeds, day 2 fails (child DAG workflow fails visibly)
        res1 = await run_backfill(
            temporal_env.client,
            tasks,
            options=RunOptions(task_queue=queue),
            deduplicate=True,
            workflow_id_prefix=prefix,
        )
        t1_id = TaskSpec.from_task(tasks[0]).task_id()
        t2_id = TaskSpec.from_task(tasks[1]).task_id()
        assert res1[t1_id].succeeded()
        assert res1[t2_id].has_failures()

        # Fix outage and re-run with deduplicate=True -> day 1 is ALREADY_DONE, day 2 SUCCEEDS!
        marker.write_text("ok")
        res2 = await run_backfill(
            temporal_env.client,
            tasks,
            options=RunOptions(task_queue=queue),
            deduplicate=True,
            workflow_id_prefix=prefix,
        )
        assert res2[t1_id].succeeded()
        assert res2[t1_id].outcomes[t1_id].status == TaskStatus.ALREADY_DONE
        assert res2[t2_id].succeeded()
        assert (tmp_path / "bf_2026-06-02.txt").read_text() == "2026-06-02"


# ---------------------------------------------------------------------------
# 9. History reconstruction: zero phantom PENDING nodes on logical_date_param
# ---------------------------------------------------------------------------


@dataclass(frozen=True)
class _LogicalDateRoot(Task):
    work_dir: str
    run_date: date = date(2000, 1, 1)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/sched_{self.run_date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(self.run_date.isoformat())


async def test_history_reconstruction_no_phantom_pending_node_on_logical_date(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"hist-ld-{run_key}"
    wf_id = f"gooigi-hist-ld-{run_key}"
    app = create_ui_app(temporal_env.client)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        task = _LogicalDateRoot(work_dir=str(tmp_path))
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=TaskSpec.from_task(task),
                logical_date_param="run_date",
                logical_date_format="date",
            ),
            id=wf_id,
            task_queue=queue,
        )
        summary = await handle.result()
        assert summary.succeeded()

        detail = (
            await http.get("/api/runs/detail", params={"workflow_id": wf_id})
        ).json()
        assert detail["total_tasks"] == 1
        assert detail["counts"]["PENDING"] == 0
        assert detail["counts"]["SUCCEEDED"] == 1
        assert detail["root_task_id"] == summary.root_task_id
        assert detail["root_task_id"] in detail["nodes"]


# ---------------------------------------------------------------------------
# 10. Web UI Backfills & Schedules endpoints + force rerun + trusted hosts
# ---------------------------------------------------------------------------


async def test_ui_backfills_schedules_and_force_rerun(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-ops-{run_key}"
    bf_id = f"ui-bf-{run_key}"
    sched_id = f"ui-sched-{run_key}"
    app = create_ui_app(temporal_env.client)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        # Backfill list + detail
        t = _LocalLeaf(name="bf1", work_dir=str(tmp_path))
        bf_handle = await start_backfill_workflow(
            temporal_env.client,
            [t],
            options=RunOptions(task_queue=queue),
            workflow_id=bf_id,
        )
        await bf_handle.result()

        bf_list = await http.get("/api/backfills")
        assert bf_list.status_code == 200
        bf_detail = await http.get(
            "/api/backfills/detail", params={"workflow_id": bf_id}
        )
        assert bf_detail.status_code == 200
        bd = bf_detail.json()
        assert bd["workflow_id"] == bf_id
        assert bd["total"] == 1
        assert bd["succeeded"] == 1

        # Schedules list, pause, unpause, trigger, delete
        await schedule_task(
            temporal_env.client,
            _LocalLeaf(name="sched1", work_dir=str(tmp_path)),
            schedule_id=sched_id,
            cron_expressions=["0 6 * * *"],
            time_zone_name="UTC",
            options=RunOptions(task_queue=queue),
            paused=False,
        )
        s_list = await http.get("/api/schedules")
        assert s_list.status_code == 200
        assert any(s["id"] == sched_id for s in s_list.json()["schedules"])

        assert (
            await http.post(
                "/api/schedules/pause",
                params={"schedule_id": sched_id},
                json={"note": "maint"},
            )
        ).status_code == 200
        assert (
            await http.post("/api/schedules/unpause", params={"schedule_id": sched_id})
        ).status_code == 200
        assert (
            await http.post("/api/schedules/delete", params={"schedule_id": sched_id})
        ).status_code == 200

        # Trigger + Force Rerun via UI API
        counter_path = tmp_path / "ui_force_counter.txt"
        ext_path = tmp_path / "ui_force_ext.txt"
        ext_path.write_text("ready")
        up_path = tmp_path / "ui_force_up.txt"
        trig_resp = await http.post(
            "/api/runs/trigger",
            json={
                "task": f"{_DownstreamCounter.__module__}:{_DownstreamCounter.__name__}",
                "params": {
                    "ext_path": str(ext_path),
                    "up_path": str(up_path),
                    "out_path": str(counter_path),
                },
                "task_queue": queue,
            },
        )
        assert trig_resp.status_code == 201
        wf1 = trig_resp.json()["workflow_id"]
        await temporal_env.client.get_workflow_handle_for(DAGWorkflow.run, wf1).result()
        assert counter_path.read_text() == "1"
        assert up_path.read_text() == "1"

        # Force root rerun via UI API
        rr = await http.post(
            "/api/runs/rerun",
            params={"workflow_id": wf1},
            json={"force": True},
        )
        assert rr.status_code == 201
        wf2 = rr.json()["workflow_id"]
        await temporal_env.client.get_workflow_handle_for(DAGWorkflow.run, wf2).result()
        assert counter_path.read_text() == "2"
        assert up_path.read_text() == "1"


def test_trusted_hosts_allows_wildcard_with_allowed_modules_warning(
    capsys: pytest.CaptureFixture[str],
) -> None:
    res = _resolve_trusted_hosts("0.0.0.0", allowed_modules=["my_company.pipelines"])
    assert res is None
    assert "--allowed-hosts" in capsys.readouterr().err


def test_cli_flags_cleanup_and_force_upstream() -> None:
    # --durable removed from `gooigi run`
    with pytest.raises(SystemExit):
        build_parser().parse_args(["mod:Task", "--durable"])

    args = build_parser().parse_args(
        ["mod:Task", "--workflow-id", "my-wf-1", "--force", "--force-upstream"]
    )
    assert args.workflow_id == "my-wf-1"
    assert args.force is True
    assert args.force_upstream is True

    sched_args = build_schedule_parser().parse_args(
        ["mod:Task", "--schedule-id", "s1", "--cron", "0 6 * * *", "--force-upstream"]
    )
    assert sched_args.force_upstream is True

    bf_args = build_backfill_parser().parse_args(
        [
            "mod:Task",
            "--date-param",
            "d",
            "--start",
            "2026-01-01",
            "--end",
            "2026-01-02",
            "--force-upstream",
        ]
    )
    assert bf_args.force_upstream is True
