"""Tests for failure propagation, live Query inspection, and Luigi ASCII summaries."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass
from pathlib import Path
import threading
import uuid

import pytest
from temporalio.client import WorkflowFailureError
from temporalio.exceptions import ApplicationError
from temporalio.testing import WorkflowEnvironment

from temporal_luigi import (
    DAGRunInput,
    ExecutionSummary,
    LocalTarget,
    LuigiDAGWorkflow,
    LuigiTask,
    TaskSpec,
    TaskStatus,
    create_worker,
    extract_summary_from_error,
    run_task,
)

_GATES: dict[str, tuple[threading.Event, threading.Event]] = {}


@dataclass(frozen=True)
class PreCompletedTask(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/pre_done.txt")

    def run(self) -> None:
        self.output().write_text("done")


@dataclass(frozen=True)
class GoodSiblingTask(LuigiTask):
    work_dir: str

    def requires(self) -> LuigiTask:
        return PreCompletedTask(work_dir=self.work_dir)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/good.txt")

    def run(self) -> None:
        self.output().write_text("good-result")


@dataclass(frozen=True)
class BadSiblingTask(LuigiTask):
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/bad.txt")

    def run(self) -> None:
        raise ValueError("simulated pipeline error")


@dataclass(frozen=True)
class SummaryRootTask(LuigiTask):
    work_dir: str

    def requires(self) -> list[LuigiTask]:
        return [
            GoodSiblingTask(work_dir=self.work_dir),
            BadSiblingTask(work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/summary_root.txt")

    def run(self) -> None:
        self.output().write_text("root-result")


@dataclass(frozen=True)
class GatedTask(LuigiTask):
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
            task_queue=queue,
            fail_workflow_on_task_error=False,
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

        ascii_box = summary.format_ascii()
        assert "===== Luigi Execution Summary =====" in ascii_box
        assert "Scheduled 4 tasks of which:" in ascii_box
        assert "1 ALREADY_DONE" in ascii_box
        assert "1 SUCCEEDED" in ascii_box
        assert "1 FAILED" in ascii_box
        assert "1 UPSTREAM_FAILED" in ascii_box
        assert "simulated pipeline error" in ascii_box
        assert ":(" in ascii_box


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
            LuigiDAGWorkflow.run,
            DAGRunInput(root=spec),
            id=f"live-query-{gate_key}",
            task_queue=queue,
        )

        # Wait until the task has entered run()
        assert await asyncio.to_thread(started.wait, 10.0)

        live_summary: ExecutionSummary = await handle.query(
            LuigiDAGWorkflow.get_summary
        )
        assert live_summary.root_task_id == spec.task_id()
        assert live_summary.outcomes[spec.task_id()].status == TaskStatus.RUNNING
        assert "in flight" in live_summary.format_ascii()

        # Release the task and confirm completion
        release.set()
        final_summary: ExecutionSummary = await handle.result()
        assert final_summary.succeeded()
        assert final_summary.outcomes[spec.task_id()].status == TaskStatus.SUCCEEDED
        assert ":)" in final_summary.format_ascii()


async def test_fail_workflow_on_task_error_by_default_attaches_summary(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    queue = f"fail-wf-q-{uuid.uuid4().hex[:8]}"
    root = SummaryRootTask(work_dir=str(tmp_path))

    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError) as exc_info:
            await run_task(
                temporal_env.client,
                root,
                task_queue=queue,
            )

        cause = exc_info.value.cause
        assert isinstance(cause, ApplicationError)
        assert cause.non_retryable is True
        assert cause.type == "LuigiDAGFailed"
        assert "===== Luigi Execution Summary =====" in cause.message
        assert "FAILED" in cause.message
        assert len(cause.details) == 1

        summary = extract_summary_from_error(exc_info.value)
        assert summary is not None
        assert summary.has_failures()
        assert summary.counts()[TaskStatus.FAILED] == 1
        assert summary.counts()[TaskStatus.UPSTREAM_FAILED] == 1
