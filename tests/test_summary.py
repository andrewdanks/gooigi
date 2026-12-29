"""Tests for failure propagation, live Query inspection, and execution summaries."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
import threading
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import ActivityEnvironment, WorkflowEnvironment

from gooigi import (
    ExecutionSummary,
    LocalTarget,
    RunOptions,
    Task,
    TaskConfig,
    TaskStatus,
    create_worker,
    extract_summary_from_error,
    run_task,
)
from gooigi.activities import GooigiActivities
from gooigi.spec import TaskSpec
from gooigi.workflow import DAGRunInput, DAGWorkflow

_GATES: dict[str, tuple[threading.Event, threading.Event]] = {}


@dataclass(frozen=True)
class PreCompletedTask(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/pre_done.txt")

    def run(self) -> None:
        self.output().write_text("done")


@dataclass(frozen=True)
class GoodSiblingTask(Task):
    work_dir: str

    def requires(self) -> Task:
        return PreCompletedTask(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/good.txt")

    def run(self) -> None:
        self.output().write_text("good-result")


@dataclass(frozen=True)
class BadSiblingTask(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bad.txt")

    def run(self) -> None:
        raise ValueError("simulated pipeline error")


@dataclass(frozen=True)
class SummaryRootTask(Task):
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            GoodSiblingTask(work_dir=self.work_dir),
            BadSiblingTask(work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/summary_root.txt")

    def run(self) -> None:
        self.output().write_text("root-result")


@dataclass(frozen=True)
class GatedTask(Task):
    gate_key: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gated.txt")

    def run(self) -> None:
        started, release = _GATES[self.gate_key]
        started.set()
        release.wait(timeout=10.0)
        self.output().write_text("unblocked")


async def test_partial_failure_isolation_and_exact_summary_counts(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"summary-q-{uuid.uuid4().hex[:8]}"
    work_dir = str(tmp_path)

    # Pre-materialize PreCompletedTask so we exercise ALREADY_DONE alongside
    # SUCCEEDED, FAILED, and UPSTREAM_FAILED in one DAG run.
    PreCompletedTask(work_dir=work_dir).output().write_text("already-here")

    root = SummaryRootTask(work_dir=work_dir)
    good = GoodSiblingTask(work_dir=work_dir)
    bad = BadSiblingTask(work_dir=work_dir)
    pre = PreCompletedTask(work_dir=work_dir)

    async with create_worker(temporal_env.client, task_queue=queue):
        summary = await run_task(
            temporal_env.client,
            root,
            options=RunOptions(task_queue=queue, fail_workflow_on_task_error=False),
        )

        assert summary.has_failures()
        assert not summary.succeeded()

        counts = summary.counts()
        assert counts[TaskStatus.ALREADY_DONE] == 1
        assert counts[TaskStatus.SUCCEEDED] == 1
        assert counts[TaskStatus.FAILED] == 1
        assert counts[TaskStatus.UPSTREAM_FAILED] == 1

        assert (
            summary.outcomes[TaskSpec.from_task(pre).task_id()].status
            == TaskStatus.ALREADY_DONE
        )
        assert (
            summary.outcomes[TaskSpec.from_task(good).task_id()].status
            == TaskStatus.SUCCEEDED
        )
        assert (
            summary.outcomes[TaskSpec.from_task(bad).task_id()].status
            == TaskStatus.FAILED
        )
        assert (
            summary.outcomes[TaskSpec.from_task(root).task_id()].status
            == TaskStatus.UPSTREAM_FAILED
        )

        # Independent good branch must have completed its work
        assert good.output().read_text() == "good-result"
        assert not root.output().exists()

        rendered = summary.format()
        assert rendered == str(summary)
        assert not hasattr(summary, "format_ascii")
        assert "✗ Gooigi Run · FAILED" in rendered
        assert "4 total" in rendered
        assert "1 failed" in rendered
        assert "1 upstream failed" in rendered
        assert "1 succeeded" in rendered
        assert "1 already done" in rendered
        assert "✗ Failed (1)" in rendered
        assert "! Upstream Failed (1)" in rendered
        assert "✓ Succeeded (1)" in rendered
        assert "⊘ Already Done (1)" in rendered
        assert "BadSiblingTask(" in rendered
        assert "└ ValueError: simulated pipeline error" in rendered
        # Failures must appear before succeeded/already-done sections
        assert rendered.index("✗ Failed (1)") < rendered.index("✓ Succeeded (1)")
        assert rendered.index("✓ Succeeded (1)") < rendered.index("⊘ Already Done (1)")
        # Workflow timestamps populate duration metadata
        assert summary.duration_seconds is not None
        assert summary.outcomes[TaskSpec.from_task(good).task_id()].label is not None
        assert (
            summary.outcomes[TaskSpec.from_task(good).task_id()].duration_seconds
            is not None
        )


async def test_live_workflow_query_reports_running_state(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    gate_key = uuid.uuid4().hex[:8]
    queue = f"query-q-{gate_key}"
    started = threading.Event()
    release = threading.Event()
    _GATES[gate_key] = (started, release)

    task = GatedTask(gate_key=gate_key, work_dir=str(tmp_path))
    spec = TaskSpec.from_task(task)

    async with create_worker(temporal_env.client, task_queue=queue):
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(root=spec),
            id=f"live-query-{gate_key}",
            task_queue=queue,
        )

        # Wait until the task has entered run()
        assert await asyncio.to_thread(started.wait, 10.0)

        live_summary: ExecutionSummary = await handle.query(DAGWorkflow.get_summary)
        assert live_summary.root_task_id == spec.task_id()
        assert live_summary.outcomes[spec.task_id()].status == TaskStatus.RUNNING
        live_text = live_summary.format()
        assert "● Gooigi Run · RUNNING" in live_text
        assert "● Running (1)" in live_text
        assert live_summary.duration_seconds is None

        # Release the task and confirm completion
        release.set()
        final_summary: ExecutionSummary = await handle.result()
        assert final_summary.succeeded()
        assert final_summary.outcomes[spec.task_id()].status == TaskStatus.SUCCEEDED
        assert "✓ Gooigi Run · SUCCEEDED" in final_summary.format()
        assert final_summary.duration_seconds is not None


async def test_fail_workflow_on_task_error_by_default_attaches_summary(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"fail-wf-q-{uuid.uuid4().hex[:8]}"
    root = SummaryRootTask(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client, root, options=RunOptions(task_queue=queue)
            )

        cause = exc_info.value.cause
        assert isinstance(cause, ApplicationError)
        assert cause.non_retryable is True
        assert cause.type == "DAGFailed"
        assert "✗ Gooigi Run · FAILED" in cause.message
        assert "✗ Failed (1)" in cause.message
        assert "\x1b[" not in cause.message
        assert len(cause.details) == 1

        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        assert summary.has_failures()
        assert summary.counts()[TaskStatus.FAILED] == 1
        assert summary.counts()[TaskStatus.UPSTREAM_FAILED] == 1


@dataclass(frozen=True)
class ProgressReportingTask(Task):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/progress.txt")

    def run(self) -> None:
        self.set_status_message("Loading batch 1/2")
        self.set_progress_percentage(50.0)
        self.set_status_message("Finalizing")
        self.set_progress_percentage(100.0)
        self.output().write_text("done")


async def test_status_message_and_progress_percentage_heartbeats(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    task = ProgressReportingTask(work_dir=str(tmp_path))
    activities = GooigiActivities(temporal_env.client)
    act_env = ActivityEnvironment()

    heartbeats: list[tuple[object, ...]] = []
    act_env.on_heartbeat = lambda *details: heartbeats.append(details)

    await act_env.run(activities.run, TaskSpec.from_task(task))
    # Drain any pending call_soon_threadsafe callbacks
    await asyncio.sleep(0)

    assert task.output().read_text() == "done"
    assert len(heartbeats) >= 2
    payloads = [h[0] for h in heartbeats if h]
    assert any(
        isinstance(p, dict) and p.get("status_message") == "Loading batch 1/2"
        for p in payloads
    )
    assert any(
        isinstance(p, dict)
        and p.get("status_message") == "Finalizing"
        and p.get("progress_percentage") == 100.0
        for p in payloads
    )


@dataclass(frozen=True)
class ResumableCheckpointTask(Task):
    total_items: int
    work_dir: str
    config = TaskConfig(
        max_attempts=3,
        retry_initial_interval_seconds=0.05,
        heartbeat_timeout_seconds=2,
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/checkpoint_out.json")

    def run(self) -> None:
        done: list[int] = list(self.get_last_checkpoint(default=[]))
        resumed_from = len(done)

        for idx in range(resumed_from, self.total_items):
            done.append(idx)
            # Call set_checkpoint first so the initial unthrottled heartbeat carries it
            self.set_checkpoint(list(done))
            self.set_status_message(f"Processed {len(done)}/{self.total_items}")
            self.set_progress_percentage((len(done) / self.total_items) * 100.0)
            if resumed_from == 0 and len(done) == 2:
                # Allow heartbeat to flush to Temporal before simulating crash
                import time

                time.sleep(0.4)
                raise RuntimeError("Simulated mid-batch crash after item 2")

        self.output().write_json({"processed": done, "resumed_from": resumed_from})


async def test_resumable_task_reads_last_checkpoint_across_retry(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"ckpt-q-{uuid.uuid4().hex[:8]}"
    task = ResumableCheckpointTask(total_items=5, work_dir=str(tmp_path))

    async with create_worker(
        temporal_env.client,
        task_queue=queue,
        heartbeat_interval_seconds=0.1,
    ):
        summary = await run_task(
            temporal_env.client, task, options=RunOptions(task_queue=queue)
        )
        assert summary.succeeded()
        data = task.output().read_json()
        assert data["processed"] == [0, 1, 2, 3, 4]
        assert data["resumed_from"] >= 1


def test_format_execution_summary_capping_slowest_and_verbose() -> None:
    from gooigi import TaskOutcome, format_execution_summary

    outcomes: dict[str, TaskOutcome] = {
        "m.Fail:1": TaskOutcome(
            task_id="m.Fail:1",
            status=TaskStatus.FAILED,
            label="FailTask(id=1)",
            error="RuntimeError: boom\nsecond detail line",
            started_at="2026-01-15T10:00:00+00:00",
            finished_at="2026-01-15T10:00:01.200000+00:00",
        ),
    }
    for i in range(15):
        outcomes[f"m.Ok:{i}"] = TaskOutcome(
            task_id=f"m.Ok:{i}",
            status=TaskStatus.SUCCEEDED,
            label=f"ShardTask(i={i})",
            started_at="2026-01-15T10:00:00+00:00",
            finished_at=f"2026-01-15T10:00:{i + 1:02d}+00:00",
        )
    for i in range(8):
        outcomes[f"m.Done:{i}"] = TaskOutcome(
            task_id=f"m.Done:{i}",
            status=TaskStatus.ALREADY_DONE,
            label=f"CachedTask(i={i})",
        )

    summary = ExecutionSummary(
        root_task_id="m.Fail:1",
        outcomes=outcomes,
        started_at="2026-01-15T10:00:00+00:00",
        finished_at="2026-01-15T10:01:24+00:00",
    )

    compact = format_execution_summary(summary)
    assert "✗ Gooigi Run · FAILED" in compact
    assert "1m 24s" in compact
    assert "Root    FailTask(id=1)" in compact
    assert "24 total · 1 failed · 15 succeeded · 8 already done" in compact
    assert "✗ Failed (1)" in compact
    assert "    └ RuntimeError: boom\n      second detail line" in compact
    assert "✓ Succeeded (15, slowest 10)" in compact
    # Slowest task (15.0s) appears first; fastest tasks are capped out
    assert "ShardTask(i=14)" in compact
    assert "15.0s" in compact
    assert "ShardTask(i=0)" not in compact
    assert "… +5 more succeeded" in compact
    assert "⊘ Already Done (8)" in compact
    assert "… +3 more already done" in compact
    assert "\x1b[" not in compact

    expanded = format_execution_summary(summary, verbose=True)
    assert "✓ Succeeded (15)" in expanded
    assert "ShardTask(i=0)" in expanded
    assert "ShardTask(i=14)" in expanded
    assert "CachedTask(i=7)" in expanded
    assert "… +" not in expanded


def test_format_execution_summary_color_preserves_alignment() -> None:
    import re

    from gooigi import TaskOutcome, format_execution_summary

    summary = ExecutionSummary(
        root_task_id="m.Root:1",
        outcomes={
            "m.Root:1": TaskOutcome(
                task_id="m.Root:1",
                status=TaskStatus.SUCCEEDED,
                label="DailyReport(date='2026-01-15')",
                started_at="2026-01-15T10:00:00+00:00",
                finished_at="2026-01-15T10:00:01.400000+00:00",
            ),
            "m.Pre:2": TaskOutcome(
                task_id="m.Pre:2",
                status=TaskStatus.ALREADY_DONE,
                label="FetchEvents(date='2026-01-15')",
            ),
        },
        started_at="2026-01-15T10:00:00+00:00",
        finished_at="2026-01-15T10:00:01.400000+00:00",
    )

    plain = format_execution_summary(summary, color=False)
    colored = format_execution_summary(summary, color=True)
    assert "\x1b[" not in plain
    assert "\x1b[" in colored
    stripped = re.sub(r"\x1b\[[0-9;]*m", "", colored)
    assert stripped == plain


def test_format_duration_and_coerce_backwards_compatibility() -> None:
    from gooigi._formatting import coerce_execution_summary
    from gooigi.models import _format_duration

    assert _format_duration(0.0) == "0ms"
    assert _format_duration(0.0004) == "<1ms"
    assert _format_duration(0.042) == "42ms"
    assert _format_duration(0.9999) == "1.0s"
    assert _format_duration(1.44) == "1.4s"
    assert _format_duration(59.99) == "1m 0s"
    assert _format_duration(125.0) == "2m 5s"
    assert _format_duration(3840.0) == "1h 4m"

    # Legacy serialized payload (pre-label/timestamp fields) still coerces cleanly
    legacy = coerce_execution_summary(
        {
            "root_task_id": "m.Old:abc",
            "outcomes": {
                "m.Old:abc": {
                    "task_id": "m.Old:abc",
                    "status": "SUCCEEDED",
                    "error": None,
                }
            },
        }
    )
    assert legacy.root_task_id == "m.Old:abc"
    assert legacy.outcomes["m.Old:abc"].label is None
    assert legacy.duration_seconds is None

    # New payload preserves labels and timestamps
    modern = coerce_execution_summary(
        {
            "root_task_id": "m.New:def",
            "started_at": "2026-01-15T10:00:00+00:00",
            "finished_at": "2026-01-15T10:00:02.500000+00:00",
            "outcomes": {
                "m.New:def": {
                    "task_id": "m.New:def",
                    "status": "SUCCEEDED",
                    "error": None,
                    "label": "NewTask(x=1)",
                    "started_at": "2026-01-15T10:00:00+00:00",
                    "finished_at": "2026-01-15T10:00:02.500000+00:00",
                }
            },
        }
    )
    assert modern.outcomes["m.New:def"].label == "NewTask(x=1)"
    assert modern.duration_seconds == pytest.approx(2.5)


def test_run_local_populates_summary_labels_and_timings(tmp_path: Path) -> None:
    from gooigi import run_local

    task = GoodSiblingTask(work_dir=str(tmp_path))
    summary = run_local(task)
    assert summary.succeeded()
    assert summary.duration_seconds is not None
    good_id = TaskSpec.from_task(task).task_id()
    assert summary.outcomes[good_id].label == TaskSpec.from_task(task).display_name()
    assert summary.outcomes[good_id].duration_seconds is not None
    rendered = summary.format()
    assert "✓ Gooigi Run · SUCCEEDED" in rendered
    assert "GoodSiblingTask(" in rendered


def test_cli_color_detection_and_verbose_flag(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from gooigi.cli import _should_use_color, build_parser

    class _FakeStream:
        def __init__(self, tty: bool) -> None:
            self._tty = tty

        def isatty(self) -> bool:
            return self._tty

    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.delenv("FORCE_COLOR", raising=False)
    monkeypatch.setenv("TERM", "xterm-256color")

    assert _should_use_color(_FakeStream(True)) is True
    assert _should_use_color(_FakeStream(False)) is False

    monkeypatch.setenv("NO_COLOR", "1")
    assert _should_use_color(_FakeStream(True)) is False

    monkeypatch.delenv("NO_COLOR", raising=False)
    monkeypatch.setenv("FORCE_COLOR", "1")
    assert _should_use_color(_FakeStream(False)) is True

    monkeypatch.delenv("FORCE_COLOR", raising=False)
    monkeypatch.setenv("TERM", "dumb")
    assert _should_use_color(_FakeStream(True)) is False

    args = build_parser().parse_args(["mod:Task", "--local", "--verbose"])
    assert args.verbose is True
