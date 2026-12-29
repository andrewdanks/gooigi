"""End-to-end and API tests for the optional Gooigi Web UI."""

from __future__ import annotations

import asyncio
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from pathlib import Path
import threading
from typing import Any
from unittest.mock import AsyncMock, MagicMock, patch
import uuid

import httpx
import pytest
from temporalio.client import WorkflowFailureError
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
)
from gooigi.cli import build_ui_parser, main
from gooigi.spec import TaskSpec
from gooigi.ui import create_ui_app, create_ui_app_from_config
from gooigi.workflow import DAGRunInput, DAGWorkflow

_GATES: dict[str, threading.Event] = {}
_REACHED: dict[str, threading.Event] = {}


def _gate(key: str) -> threading.Event:
    return _GATES.setdefault(key, threading.Event())


def _reached(key: str) -> threading.Event:
    return _REACHED.setdefault(key, threading.Event())


@dataclass(frozen=True)
class UiLeafTask(Task):
    name: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/leaf_{self.name}.txt")

    def run(self) -> None:
        self.output().write_text(f"leaf:{self.name}")


@dataclass(frozen=True)
class UiDynamicChild(Task):
    shard: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dyn_{self.shard}.txt")

    def run(self) -> None:
        self.output().write_text(f"dyn:{self.shard}")


@dataclass(frozen=True)
class UiRootTask(Task):
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            UiLeafTask(name="a", work_dir=self.work_dir),
            UiLeafTask(name="b", work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/root.txt")

    def run(self) -> Yields[LocalTarget]:
        dyn_out = yield UiDynamicChild(shard="s1", work_dir=self.work_dir)
        self.output().write_text(dyn_out.read_text())


@dataclass(frozen=True)
class UiProgressTask(Task):
    gate_key: str
    work_dir: str
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(heartbeat_timeout_seconds=1)
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/progress_{self.gate_key}.txt")

    def run(self) -> None:
        self.set_status_message("Processing chunk 3/4")
        self.set_progress_percentage(75.0)
        self.set_checkpoint({"offset": 300, "stage": "enrich"})
        _reached(self.gate_key).set()
        _gate(self.gate_key).wait(timeout=15.0)
        self.output().write_text("done")


@dataclass(frozen=True)
class UiGpuWorkerTask(Task):
    slot: int
    gate_key: str
    work_dir: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(resources={"gpu": 1}))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_{self.slot}.txt")

    def run(self) -> None:
        _reached(f"{self.gate_key}:{self.slot}").set()
        _gate(self.gate_key).wait(timeout=15.0)
        self.output().write_text(f"gpu-{self.slot}")


@dataclass(frozen=True)
class UiParallelGpuRoot(Task):
    gate_key: str
    work_dir: str

    def requires(self) -> list[Task]:
        return [
            UiGpuWorkerTask(slot=0, gate_key=self.gate_key, work_dir=self.work_dir),
            UiGpuWorkerTask(slot=1, gate_key=self.gate_key, work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_root.txt")

    def run(self) -> None:
        self.output().write_text("all-gpu-done")


@dataclass(frozen=True)
class UiFailTask(Task):
    reason: str = "ui-failure"

    def run(self) -> None:
        raise RuntimeError(self.reason)


@dataclass(frozen=True)
class UiTypedInspectTask(Task):
    """Typed sample task for verifying dataclass field introspection."""

    work_dir: str
    count: int = 3
    ratio: float = 0.5
    dry_run: bool = False
    limit: int | None = None
    tags: list[str] = field(default_factory=lambda: ["a", "b"])
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            task_queue="analytics",
            resources={"db": 1},
            max_attempts=2,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/typed_{self.count}.json")

    def run(self) -> None:
        self.output().write_json(
            {
                "count": self.count,
                "ratio": self.ratio,
                "dry_run": self.dry_run,
                "limit": self.limit,
                "tags": self.tags,
            }
        )


@dataclass(frozen=True)
class UiFlakyLeaf(Task):
    work_dir: str
    marker_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/flaky_leaf.txt")

    def run(self) -> None:
        if not Path(self.marker_file).exists():
            raise RuntimeError("transient-upstream-outage")
        self.output().write_text("recovered")


@dataclass(frozen=True)
class UiRerunRoot(Task):
    work_dir: str
    marker_file: str

    def requires(self) -> list[Task]:
        return [
            UiLeafTask(name="stable", work_dir=self.work_dir),
            UiFlakyLeaf(work_dir=self.work_dir, marker_file=self.marker_file),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/rerun_root.txt")

    def run(self) -> None:
        self.output().write_text("rerun-ok")


class UiEnv(StrEnum):
    DEV = "dev"
    PROD = "prod"


@dataclass(frozen=True)
class UiRichTypedTask(Task):
    """Richly typed sample task with date, datetime, timedelta, enum, and Path."""

    work_dir: Path
    run_date: date = date(2026, 1, 15)
    started_at: datetime | None = None
    window: timedelta = timedelta(minutes=45)
    env: UiEnv = UiEnv.DEV

    def output(self) -> LocalTarget:
        return LocalTarget(
            str(
                self.work_dir
                / f"rich_{self.run_date.isoformat()}_{self.env.value}.json"
            )
        )

    def run(self) -> None:
        assert isinstance(self.work_dir, Path)
        assert type(self.run_date) is date
        assert self.started_at is None or isinstance(self.started_at, datetime)
        assert isinstance(self.window, timedelta)
        assert isinstance(self.env, UiEnv)
        self.output().write_json(
            {
                "run_date": self.run_date.isoformat(),
                "started_at": self.started_at.astimezone(UTC).isoformat()
                if self.started_at
                else None,
                "window_seconds": self.window.total_seconds(),
                "env": self.env.value,
            }
        )


class _NotATask:
    pass


async def test_ui_health_index_and_completed_dag_snapshot(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-dag-q-{run_key}"
    wf_id = f"gooigi-ui-dag-{run_key}"

    app = create_ui_app(temporal_env.client, target_host="local-test")
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
    ):
        # Root HTML & health endpoints
        idx = await http.get("/")
        assert idx.status_code == 200
        assert "Gooigi" in idx.text

        health = await http.get("/api/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert "target_host" not in health.json()

        # Execute a DAG with static deps and dynamic yield
        root = UiRootTask(work_dir=str(tmp_path))
        summary = await run_task(
            temporal_env.client,
            root,
            workflow_id=wf_id,
            options=RunOptions(task_queue=queue),
        )
        assert summary.succeeded()

        # Poll visibility until the workflow appears in list_runs
        found = None
        for _ in range(150):
            resp = await http.get("/api/runs", params={"status": "COMPLETED"})
            assert resp.status_code == 200
            runs = resp.json()["runs"]
            found = next((r for r in runs if r["workflow_id"] == wf_id), None)
            if found is not None:
                break
            await asyncio.sleep(0.1)

        assert found is not None
        assert found["status"] == "COMPLETED"
        assert "UiRootTask" in found["summary"]
        assert found["task_family"] == "UiRootTask"

        # Completed DAG reconstructs full graph from Temporal event history instantly
        detail_resp = await http.get("/api/runs/detail", params={"workflow_id": wf_id})
        assert detail_resp.status_code == 200
        detail = detail_resp.json()
        assert detail["workflow_id"] == wf_id
        assert detail["query_source"] == "history"
        assert detail["total_tasks"] == 4
        assert detail["counts"]["SUCCEEDED"] == 4
        assert "summary_ascii" not in detail
        assert "✓ Gooigi Run · SUCCEEDED" in detail["summary_text"]
        assert "4 succeeded" in detail["summary_text"]
        assert "UiRootTask(" in detail["summary_text"]

        root_id = TaskSpec.from_task(root).task_id()
        dyn_id = TaskSpec.from_task(
            UiDynamicChild(shard="s1", work_dir=str(tmp_path))
        ).task_id()
        assert detail["root_task_id"] == root_id
        assert detail["nodes"][dyn_id]["is_dynamic"] is True

        static_edges = [e for e in detail["edges"] if not e["dynamic"]]
        dynamic_edges = [e for e in detail["edges"] if e["dynamic"]]
        assert len(static_edges) == 2
        assert dynamic_edges == [{"source": root_id, "target": dyn_id, "dynamic": True}]


async def test_ui_live_progress_heartbeats_and_cancel(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-live-q-{run_key}"
    wf_id = f"gooigi-ui-live-{run_key}"
    gate_key = f"prog-{run_key}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(
            temporal_env.client,
            task_queue=queue,
            heartbeat_interval_seconds=0.1,
        ),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        gate_cancel = f"cancel-{run_key}"
        try:
            task = UiProgressTask(gate_key=gate_key, work_dir=str(tmp_path))
            task_id = TaskSpec.from_task(task).task_id()
            handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(root=TaskSpec.from_task(task)),
                id=wf_id,
                task_queue=queue,
            )

            # Wait until task has emitted progress + checkpoint heartbeats
            assert await asyncio.to_thread(_reached(gate_key).wait, 10.0)

            live_node = None
            for _ in range(150):
                resp = await http.get("/api/runs/detail", params={"workflow_id": wf_id})
                assert resp.status_code == 200
                node = resp.json()["nodes"].get(task_id)
                if (
                    node
                    and node.get("live")
                    and node["live"].get("progress_percentage")
                    and node["live"].get("has_checkpoint")
                ):
                    live_node = node
                    break
                await asyncio.sleep(0.1)

            assert live_node is not None
            assert live_node["status"] == "RUNNING"
            live = live_node["live"]
            assert live["progress_percentage"] == 75.0
            assert live["status_message"] == "Processing chunk 3/4"
            assert live["has_checkpoint"] is True
            assert live["checkpoint"] == {"offset": 300, "stage": "enrich"}
            assert live["attempt"] == 1
            assert live["waiting_for_resources"] is False

            # Release the gate and confirm clean completion
            _gate(gate_key).set()
            summary = await handle.result()
            assert summary.succeeded()

            # Verify cancel endpoint on a second blocked workflow
            wf_cancel = f"gooigi-ui-cancel-{run_key}"
            cancel_task = UiProgressTask(gate_key=gate_cancel, work_dir=str(tmp_path))
            cancel_handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(root=TaskSpec.from_task(cancel_task)),
                id=wf_cancel,
                task_queue=queue,
            )
            assert await asyncio.to_thread(_reached(gate_cancel).wait, 10.0)
            cancel_resp = await http.post(
                "/api/runs/cancel", params={"workflow_id": wf_cancel}
            )
            assert cancel_resp.status_code == 200
            assert cancel_resp.json()["status"] == "cancel_requested"
            _gate(gate_cancel).set()
            with pytest.raises(WorkflowFailureError):
                await cancel_handle.result()
        finally:
            _gate(gate_key).set()
            _gate(gate_cancel).set()


async def test_ui_resources_leases_waiters_and_live_capacity_update(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-res-q-{run_key}"
    rm_id = f"rm-ui-{run_key}"
    wf_id = f"gooigi-ui-gpu-{run_key}"
    gate_key = f"gpu-{run_key}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(
            temporal_env.client,
            task_queue=queue,
            heartbeat_interval_seconds=0.1,
        ),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        try:
            await ensure_resource_manager(
                temporal_env.client,
                capacity={"gpu": 1},
                workflow_id=rm_id,
                task_queue=queue,
            )

            root = UiParallelGpuRoot(gate_key=gate_key, work_dir=str(tmp_path))
            handle = await temporal_env.client.start_workflow(
                DAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(root),
                    resource_manager_id=rm_id,
                ),
                id=wf_id,
                task_queue=queue,
            )

            # Wait until 1 task holds the gpu lease and the sibling is queued as a waiter
            rm_entry = None
            for _ in range(150):
                resp = await http.get("/api/resources")
                assert resp.status_code == 200
                candidate = next(
                    (m for m in resp.json()["managers"] if m["workflow_id"] == rm_id),
                    None,
                )
                if (
                    candidate
                    and len(candidate["leases"]) == 1
                    and len(candidate["waiters"]) == 1
                ):
                    rm_entry = candidate
                    break
                await asyncio.sleep(0.1)

            assert rm_entry is not None
            gpu_pool = next(p for p in rm_entry["pools"] if p["name"] == "gpu")
            assert gpu_pool["used"] == 1
            assert gpu_pool["capacity"] == 1
            assert gpu_pool["waiting_tasks"] == 1
            assert rm_entry["leases"][0]["workflow_id"] == wf_id
            assert rm_entry["waiters"][0]["workflow_id"] == wf_id

            # Also verify the DAG detail flags the waiting sibling with waiting_for_resources=True
            dag_resp = await http.get("/api/runs/detail", params={"workflow_id": wf_id})
            assert dag_resp.status_code == 200
            waiting_nodes = [
                n
                for n in dag_resp.json()["nodes"].values()
                if n.get("live") and n["live"].get("waiting_for_resources")
            ]
            assert len(waiting_nodes) == 1

            # Dynamically increase gpu capacity from 1 -> 2 via the UI API to unblock the waiter!
            cap_resp = await http.post(
                "/api/resources/capacity",
                params={"workflow_id": rm_id},
                json={"capacity": {"gpu": 2}},
            )
            assert cap_resp.status_code == 200

            # Wait until both slots are running concurrently (0 waiters, 2 active leases)
            both_running = False
            for _ in range(200):
                r0 = _reached(f"{gate_key}:0").is_set()
                r1 = _reached(f"{gate_key}:1").is_set()
                if r0 and r1:
                    both_running = True
                    break
                await asyncio.sleep(0.05)
            assert both_running

            _gate(gate_key).set()
            summary = await handle.result()
            assert summary.succeeded()
        finally:
            _gate(gate_key).set()


async def test_ui_error_responses_and_failed_workflow_fallback(
    temporal_env: WorkflowEnvironment,
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-err-q-{run_key}"
    wf_id = f"gooigi-ui-fail-{run_key}"

    # Run a failing workflow, then stop the worker so UI must fall back to error details
    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError):
            await run_task(
                temporal_env.client,
                UiFailTask(reason="disk-full"),
                workflow_id=wf_id,
                options=RunOptions(task_queue=queue),
            )

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://test",
        headers={"X-Gooigi-Request": "1"},
    ) as http:
        # Failed workflow with no active worker reconstructs full details from history
        failed_resp = await http.get("/api/runs/detail", params={"workflow_id": wf_id})
        assert failed_resp.status_code == 200
        failed_detail = failed_resp.json()
        assert failed_detail["status"] == "FAILED"
        assert failed_detail["query_source"] == "history"
        assert failed_detail["counts"]["FAILED"] == 1
        node = next(iter(failed_detail["nodes"].values()))
        assert node["params"] == {"reason": "disk-full"}
        assert "disk-full" in (node["error"] or "")
        tb = node["error_traceback"]
        assert tb is not None
        assert "Traceback (most recent call last):" in tb
        assert "RuntimeError: disk-full" in tb
        assert "test_ui.py" in tb

        # 404 on unknown workflow
        missing = await http.get(
            "/api/runs/detail", params={"workflow_id": "does-not-exist-xyz"}
        )
        assert missing.status_code == 404

        # 400 on bad query params / payloads
        assert (await http.get("/api/runs", params={"limit": "abc"})).status_code == 400
        assert (
            await http.get("/api/runs", params={"status": "BOGUS"})
        ).status_code == 400
        assert (
            await http.post(
                "/api/resources/capacity",
                params={"workflow_id": "rm-none"},
                json={"capacity": {"db": -1}},
            )
        ).status_code == 400
        assert (
            await http.post(
                "/api/resources/capacity",
                params={"workflow_id": "rm-none"},
                json={"bad": 1},
            )
        ).status_code == 400


async def test_ui_inspect_dataclass_fields_and_adhoc_trigger(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-trig-q-{run_key}"
    spec_str = f"{UiTypedInspectTask.__module__}:{UiTypedInspectTask.__name__}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        # 1. Inspect locally importable dataclass task
        insp = await http.get("/api/tasks/inspect", params={"spec": spec_str})
        assert insp.status_code == 200
        info = insp.json()
        assert info["importable"] is True
        assert info["class_name"] == "UiTypedInspectTask"
        assert "dataclass field introspection" in (info["doc"] or "")
        by_name = {f["name"]: f for f in info["fields"]}
        assert "config" not in by_name
        assert by_name["work_dir"]["input_type"] == "str"
        assert by_name["work_dir"]["required"] is True
        assert by_name["count"]["input_type"] == "int"
        assert by_name["count"]["default"] == 3
        assert by_name["ratio"]["input_type"] == "float"
        assert by_name["dry_run"]["input_type"] == "bool"
        assert by_name["limit"]["input_type"] == "int"
        assert by_name["limit"]["nullable"] is True
        assert by_name["tags"]["input_type"] == "json"
        assert by_name["tags"]["default"] == ["a", "b"]
        assert info["default_config"]["task_queue"] == "analytics"
        assert info["default_config"]["resources"] == {"db": 1}

        # 2. Inspect remote/nonexistent module returns importable=False cleanly
        remote = await http.get(
            "/api/tasks/inspect", params={"spec": "nonexistent.pkg:RemoteJob"}
        )
        assert remote.status_code == 200
        assert remote.json()["importable"] is False
        assert remote.json()["fields"] == []

        # 3. Inspect non-Task or malformed spec returns 400
        bad_cls = f"{_NotATask.__module__}:{_NotATask.__name__}"
        assert (
            await http.get("/api/tasks/inspect", params={"spec": bad_cls})
        ).status_code == 400
        assert (
            await http.get("/api/tasks/inspect", params={"spec": "missing_colon"})
        ).status_code == 400

        # 4. Triggering with missing required param returns 400
        bad_trig = await http.post(
            "/api/runs/trigger",
            json={"task": spec_str, "params": {}, "task_queue": queue},
        )
        assert bad_trig.status_code == 400

        # 5. Trigger valid task via UI API and await completion
        rm_id = f"rm-ui-trig-{run_key}"
        await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
        )
        trig = await http.post(
            "/api/runs/trigger",
            json={
                "task": spec_str,
                "params": {"work_dir": str(tmp_path), "count": 9, "dry_run": True},
                "task_queue": queue,
                "resource_manager_id": rm_id,
                "max_attempts": 1,
            },
        )
        assert trig.status_code == 201
        trig_data = trig.json()
        assert trig_data["instantiated_locally"] is True
        assert trig_data["workflow_id"].startswith("gooigi-UiTypedInspectTask-")

        # Note: UiTypedInspectTask.config.task_queue is "analytics", so start an
        # activity worker on "analytics" or test with a default-queue task too:
        async with create_worker(
            temporal_env.client, task_queue="analytics", include_workflows=False
        ):
            handle = temporal_env.client.get_workflow_handle_for(
                DAGWorkflow.run, trig_data["workflow_id"]
            )
            summary = await handle.result()
            assert summary.succeeded()

        out_path = tmp_path / "typed_9.json"
        assert out_path.exists()
        assert '"count": 9' in out_path.read_text()
        assert '"dry_run": true' in out_path.read_text()


async def test_ui_one_click_rerun_prunes_completed_branches(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-rerun-q-{run_key}"
    wf_id = f"gooigi-ui-rerun-{run_key}"
    marker = tmp_path / "ready.flag"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        root = UiRerunRoot(work_dir=str(tmp_path), marker_file=str(marker))
        with pytest.raises(WorkflowFailureError):
            await run_task(
                temporal_env.client,
                root,
                workflow_id=wf_id,
                options=RunOptions(task_queue=queue),
            )

        # Fix the transient outage and trigger one-click re-run via UI API
        marker.write_text("ok")
        rerun_resp = await http.post("/api/runs/rerun", params={"workflow_id": wf_id})
        assert rerun_resp.status_code == 201
        rerun_data = rerun_resp.json()
        new_wf_id = rerun_data["workflow_id"]
        assert new_wf_id != wf_id
        assert rerun_data["source_workflow_id"] == wf_id

        new_handle = temporal_env.client.get_workflow_handle_for(
            DAGWorkflow.run, new_wf_id
        )
        summary = await new_handle.result()
        assert summary.succeeded()

        # Stable leaf was pruned as ALREADY_DONE; flaky leaf + root succeeded!
        detail_resp = await http.get(
            "/api/runs/detail", params={"workflow_id": new_wf_id}
        )
        assert detail_resp.status_code == 200
        detail = detail_resp.json()
        assert detail["counts"]["ALREADY_DONE"] == 1
        assert detail["counts"]["SUCCEEDED"] == 2
        assert detail["counts"]["FAILED"] == 0
        assert (tmp_path / "rerun_root.txt").read_text() == "rerun-ok"


def test_cli_ui_parser_and_flags() -> None:
    args = build_ui_parser().parse_args(
        [
            "--target-host",
            "temporal:7233",
            "--namespace",
            "prod",
            "--host",
            "0.0.0.0",
            "--port",
            "9090",
            "--open",
        ]
    )
    assert args.target_host == "temporal:7233"
    assert args.namespace == "prod"
    assert args.host == "0.0.0.0"
    assert args.port == 9090
    assert args.open_browser is True

    # --ui without --local is rejected with exit code 2
    with pytest.raises(SystemExit) as exc_info:
        main(["mod.sub:Task", "--ui"])
    assert exc_info.value.code == 2


async def test_ui_inspect_and_trigger_rich_typed_task(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-rich-q-{run_key}"
    spec_str = f"{UiRichTypedTask.__module__}:{UiRichTypedTask.__name__}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        insp = await http.get("/api/tasks/inspect", params={"spec": spec_str})
        assert insp.status_code == 200
        info = insp.json()
        by_name = {f["name"]: f for f in info["fields"]}

        assert by_name["work_dir"]["input_type"] == "str"
        assert by_name["work_dir"]["type_label"] == "Path"
        assert by_name["work_dir"]["required"] is True

        assert by_name["run_date"]["input_type"] == "date"
        assert by_name["run_date"]["has_default"] is True
        assert by_name["run_date"]["required"] is False
        assert by_name["run_date"]["default"] == "2026-01-15"

        assert by_name["started_at"]["input_type"] == "datetime"
        assert by_name["started_at"]["nullable"] is True

        assert by_name["window"]["input_type"] == "timedelta"
        assert by_name["window"]["default"] == 2700.0

        assert by_name["env"]["input_type"] == "enum"
        assert by_name["env"]["choices"] == ["dev", "prod"]
        assert by_name["env"]["default"] == "dev"

        # Invalid date / enum rejected with 400 before scheduling
        bad_date = await http.post(
            "/api/runs/trigger",
            json={
                "task": spec_str,
                "params": {"work_dir": str(tmp_path), "run_date": "not-a-date"},
                "task_queue": queue,
            },
        )
        assert bad_date.status_code == 400

        bad_enum = await http.post(
            "/api/runs/trigger",
            json={
                "task": spec_str,
                "params": {"work_dir": str(tmp_path), "env": "staging"},
                "task_queue": queue,
            },
        )
        assert bad_enum.status_code == 400

        # Valid trigger runs end-to-end through Temporal with typed values
        trig = await http.post(
            "/api/runs/trigger",
            json={
                "task": spec_str,
                "params": {
                    "work_dir": str(tmp_path),
                    "run_date": "2026-02-20",
                    "started_at": "2026-02-20T14:00:00Z",
                    "window": 3600,
                    "env": "prod",
                },
                "task_queue": queue,
            },
        )
        assert trig.status_code == 201
        wf_id = trig.json()["workflow_id"]

        handle = temporal_env.client.get_workflow_handle_for(DAGWorkflow.run, wf_id)
        summary = await handle.result()
        assert summary.succeeded()

        out = tmp_path / "rich_2026-02-20_prod.json"
        assert out.exists()
        text = out.read_text()
        assert '"run_date": "2026-02-20"' in text
        assert '"started_at": "2026-02-20T14:00:00+00:00"' in text
        assert '"window_seconds": 3600.0' in text
        assert '"env": "prod"' in text


def _make_fake_ui_client() -> MagicMock:
    fake_client = MagicMock()
    fake_client.namespace = "default"
    fake_client.service_client = MagicMock()
    fake_client.service_client.config = MagicMock(target_host="localhost:7233")
    return fake_client


@dataclass(frozen=True)
class UiAllowlistLeaf(Task):
    path: str

    def output(self) -> LocalTarget:
        return LocalTarget(self.path)


async def test_ui_read_only_blocks_all_mutating_routes() -> None:
    app = create_ui_app(_make_fake_ui_client(), read_only=True)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://testserver"
    ) as client:
        health = await client.get("/api/health")
        assert health.status_code == 200
        assert health.json()["read_only"] is True

        for path, body in [
            ("/api/runs/trigger", {"task": "mod:Cls"}),
            ("/api/runs/cancel?workflow_id=wf-1", {}),
            ("/api/runs/rerun?workflow_id=wf-1", {}),
            ("/api/backfills/cancel?workflow_id=bf-1", {}),
            ("/api/schedules/pause?schedule_id=s-1", {}),
            ("/api/schedules/unpause?schedule_id=s-1", {}),
            ("/api/schedules/trigger?schedule_id=s-1", {}),
            ("/api/schedules/delete?schedule_id=s-1", {}),
            ("/api/resources/capacity?workflow_id=rm-1", {"capacity": {"db": 1}}),
        ]:
            resp = await client.post(path, json=body)
            assert resp.status_code == 403, (
                f"Expected 403 for {path}, got {resp.status_code}"
            )
            assert "read-only" in resp.json()["error"].lower()


async def test_ui_csrf_origin_check_blocks_cross_origin_posts() -> None:
    app = create_ui_app(_make_fake_ui_client(), read_only=False)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport, base_url="http://testserver"
    ) as client:
        resp = await client.post(
            "/api/runs/trigger",
            json={"task": "mod:Cls"},
            headers={
                "Origin": "https://evil.example",
                "X-Gooigi-Request": "1",
            },
        )
        assert resp.status_code == 403
        assert "cross-origin" in resp.json()["error"].lower()

        resp_null = await client.post(
            "/api/runs/trigger",
            json={"task": "mod:Cls"},
            headers={"Origin": "null", "X-Gooigi-Request": "1"},
        )
        assert resp_null.status_code == 403
        assert "cross-origin" in resp_null.json()["error"].lower()

        resp_no_hdr = await client.post(
            "/api/runs/trigger",
            json={"task": "bad_format"},
            headers={"Origin": "http://testserver"},
        )
        assert resp_no_hdr.status_code == 403
        assert "x-gooigi-request" in resp_no_hdr.json()["error"].lower()

        resp_ok = await client.post(
            "/api/runs/trigger",
            json={"task": "bad_format"},
            headers={
                "Origin": "http://testserver",
                "X-Gooigi-Request": "1",
            },
        )
        assert resp_ok.status_code == 400


def test_ui_refuses_non_loopback_bind_without_guard() -> None:
    from gooigi.ui import run_ui_server

    with pytest.raises(ValueError, match="Refusing to bind Gooigi UI"):
        run_ui_server(host="0.0.0.0")


@dataclass(frozen=True)
class UiRerunPreservedTask(Task):
    work_dir: str
    note: str = field(default="n1", metadata={"significant": False})
    config: TaskConfig = field(
        default_factory=lambda: TaskConfig(
            max_attempts=2,
            retry_initial_interval_seconds=0.25,
            retry_backoff_coefficient=1.5,
        )
    )

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/preserved.txt")

    def run(self) -> None:
        self.output().write_text(f"note={self.note}")


async def test_ui_rerun_preserves_task_id_and_retry_settings(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-preserve-q-{run_key}"
    wf_id = f"gooigi-ui-preserve-{run_key}"
    task = UiRerunPreservedTask(work_dir=str(tmp_path), note="first")
    orig_spec = TaskSpec.from_task(task)

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(
                root=orig_spec,
                max_dynamic_waves=17,
                lease_renew_interval_seconds=42.5,
                check_max_attempts=5,
            ),
            id=wf_id,
            task_queue=queue,
        )
        await handle.result()

        # Rerun with params_override changing insignificant param: task_id() must match!
        resp = await http.post(
            "/api/runs/rerun",
            params={"workflow_id": wf_id},
            json={"params": {"work_dir": str(tmp_path), "note": "second"}},
        )
        assert resp.status_code == 201
        new_wf_id = resp.json()["workflow_id"]
        new_handle = temporal_env.client.get_workflow_handle_for(
            DAGWorkflow.run, new_wf_id
        )
        await new_handle.result()

        # Verify preserved fields from the rerun workflow's start event
        history = await new_handle.fetch_history()
        started_ev = next(
            ev
            for ev in history.events
            if ev.WhichOneof("attributes")
            == "workflow_execution_started_event_attributes"
        )
        decoded = await temporal_env.client.data_converter.decode(
            list(started_ev.workflow_execution_started_event_attributes.input.payloads)
        )
        cfg = decoded[0]
        assert cfg["max_dynamic_waves"] == 17
        assert cfg["lease_renew_interval_seconds"] == 42.5
        assert cfg["check_max_attempts"] == 5
        root_cfg = cfg["root"]["config"]
        assert root_cfg["retry_initial_interval_seconds"] == 0.25
        assert root_cfg["retry_backoff_coefficient"] == 1.5
        assert cfg["root"]["insignificant_params"] == ["note"]

        # Verify task_id() was preserved across rerun
        detail = (
            await http.get("/api/runs/detail", params={"workflow_id": new_wf_id})
        ).json()
        assert detail["root_task_id"] == orig_spec.task_id()


async def test_ui_allowed_modules_restricts_inspect_and_trigger() -> None:
    app = create_ui_app(
        _make_fake_ui_client(),
        read_only=False,
        allowed_modules=(UiAllowlistLeaf.__module__,),
    )
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(
        transport=transport,
        base_url="http://testserver",
        headers={"X-Gooigi-Request": "1"},
    ) as client:
        blocked = await client.get("/api/tasks/inspect", params={"spec": "os:PathLike"})
        assert blocked.status_code == 403
        assert "allowed" in blocked.json()["error"].lower()

        blocked_trigger = await client.post(
            "/api/runs/trigger",
            json={"task": "os:PathLike"},
        )
        assert blocked_trigger.status_code == 403

        allowed_spec = f"{UiAllowlistLeaf.__module__}:{UiAllowlistLeaf.__name__}"
        ok = await client.get("/api/tasks/inspect", params={"spec": allowed_spec})
        assert ok.status_code == 200
        assert ok.json()["class_name"] == "UiAllowlistLeaf"


def test_ui_index_html_theme_filter_counts_and_xss_hardening() -> None:
    static_dir = (
        Path(__file__).resolve().parents[1] / "src" / "gooigi" / "ui" / "static"
    )
    html = (static_dir / "index.html").read_text(encoding="utf-8")
    css = (static_dir / "app.css").read_text(encoding="utf-8")
    js = (static_dir / "app.js").read_text(encoding="utf-8")

    assert 'href="static/app.css"' in html
    assert 'src="static/app.js"' in html
    assert 'href="/static/' not in html
    assert 'src="/static/' not in html
    assert "<script>" not in html
    assert "<style>" not in html
    assert "onclick=" not in html.lower()
    assert "onchange=" not in html.lower()
    assert "oninput=" not in html.lower()
    assert "onclick=" not in js.lower()
    assert "--accent: #2ea87e;" in css
    assert "--accent: #059669;" in css
    assert "updateRunFilterCounts" in js
    assert 'class="chip-count"' in html
    assert ".replace(/'/g, '&#39;')" in js
    assert 'id="readOnlyBadge"' in html
    assert "const PREFS_KEY = 'gooigi-ui-prefs';" in js


async def test_ui_security_headers_trusted_host_and_inspect_guards() -> None:
    from gooigi.ui import running_ui_server

    # Embedded server refuses non-loopback bind without guards
    with pytest.raises(ValueError, match="Refusing to bind Gooigi UI"):
        async with running_ui_server(_make_fake_ui_client(), host="0.0.0.0"):
            pass

    # GET /api/tasks/inspect blocked in read-only mode
    ro_app = create_ui_app(_make_fake_ui_client(), read_only=True)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=ro_app),
        base_url="http://testserver",
        headers={"X-Gooigi-Request": "1"},
    ) as client:
        resp = await client.get("/api/tasks/inspect", params={"spec": "os:PathLike"})
        assert resp.status_code == 403
        assert "read-only" in resp.json()["error"].lower()

    # Security headers, TrustedHostMiddleware, static assets, and inspect CSRF checks
    app = create_ui_app(
        _make_fake_ui_client(),
        read_only=False,
        allowed_hosts=("127.0.0.1", "localhost"),
    )
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://127.0.0.1:8082",
    ) as client:
        index_resp = await client.get("/")
        assert index_resp.status_code == 200
        assert index_resp.headers["x-frame-options"] == "DENY"
        assert index_resp.headers["x-content-type-options"] == "nosniff"
        assert "script-src 'self'" in index_resp.headers["content-security-policy"]

        assert (await client.get("/static/app.css")).status_code == 200
        assert (await client.get("/static/app.js")).status_code == 200

        # DNS rebinding Host rejected
        rebind = await client.get("/api/health", headers={"Host": "evil.example"})
        assert rebind.status_code == 400

        # Cross-origin and missing X-Gooigi-Request rejected on /api/tasks/inspect
        assert (
            await client.get("/api/tasks/inspect", params={"spec": "os:PathLike"})
        ).status_code == 403
        assert (
            await client.get(
                "/api/tasks/inspect",
                params={"spec": "os:PathLike"},
                headers={"Origin": "https://evil.example", "X-Gooigi-Request": "1"},
            )
        ).status_code == 403

        # Non-string workflow_id/task_queue rejected with 400 instead of 500
        bad_trig = await client.post(
            "/api/runs/trigger",
            json={"task": "mod:Cls", "task_queue": 123},
            headers={"X-Gooigi-Request": "1"},
        )
        assert bad_trig.status_code == 400


async def test_ui_slash_workflow_id_type_checks_and_cancelled_history(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-slash-q-{run_key}"
    wf_id = f"team/pipeline/{run_key}"
    rm_id = f"rm-slash-{run_key}"
    gate_key = f"ui-slash-cancel-{run_key}"

    app = create_ui_app(temporal_env.client)
    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=httpx.ASGITransport(app=app),
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        rm = await ensure_resource_manager(
            temporal_env.client,
            capacity={"db": 1},
            workflow_id=rm_id,
            task_queue=queue,
        )
        # Refuse cancelling a ResourceManagerWorkflow via /api/runs/cancel
        bad_cancel = await http.post("/api/runs/cancel", params={"workflow_id": rm_id})
        assert bad_cancel.status_code == 400
        assert "DAGWorkflow" in bad_cancel.json()["error"]

        # Start a workflow whose ID contains '/'
        task = UiProgressTask(gate_key=gate_key, work_dir=str(tmp_path))
        handle = await temporal_env.client.start_workflow(
            DAGWorkflow.run,
            DAGRunInput(root=TaskSpec.from_task(task)),
            id=wf_id,
            task_queue=queue,
        )
        # Wait until task starts running
        assert await asyncio.to_thread(_reached(gate_key).wait, 10.0)

        # Refuse updating capacity on a DAGWorkflow
        bad_cap = await http.post(
            "/api/resources/capacity",
            params={"workflow_id": wf_id},
            json={"capacity": {"db": 2}},
        )
        assert bad_cap.status_code == 400
        assert "ResourceManagerWorkflow" in bad_cap.json()["error"]

        # Fetch detail and cancel using slash-safe query-param routes
        detail_live = await http.get("/api/runs/detail", params={"workflow_id": wf_id})
        assert detail_live.status_code == 200
        assert detail_live.json()["workflow_id"] == wf_id

        cancel_resp = await http.post("/api/runs/cancel", params={"workflow_id": wf_id})
        assert cancel_resp.status_code == 200
        _gate(gate_key).set()
        with pytest.raises(WorkflowFailureError):
            await handle.result()

        # Cancelled workflow history reconstruction must NOT leave tasks stuck RUNNING
        detail_done = await http.get("/api/runs/detail", params={"workflow_id": wf_id})
        assert detail_done.status_code == 200
        nodes = detail_done.json()["nodes"]
        assert nodes
        assert all(n["status"] != "RUNNING" for n in nodes.values())

        # Invalid pagination cursor returns 400
        bad_cursor = await http.get("/api/runs", params={"next_page_token": "!!!"})
        assert bad_cursor.status_code == 400

        # allowed_modules is enforced on rerun_run
        restricted_app = create_ui_app(
            temporal_env.client, allowed_modules=("some.other.pkg",)
        )
        async with httpx.AsyncClient(
            transport=httpx.ASGITransport(app=restricted_app),
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as restricted:
            rr = await restricted.post("/api/runs/rerun", params={"workflow_id": wf_id})
            assert rr.status_code == 403
            assert "allowed" in rr.json()["error"].lower()

        await rm.terminate()


def test_parse_lease_id_supports_run_id_and_legacy_formats() -> None:
    from gooigi.ui.service import _parse_lease_id

    run_uid = str(uuid.uuid4())
    # New format with run_id
    assert _parse_lease_id(f"gooigi-Foo-1234:{run_uid}:pkg.Foo:abcdef012345#w0") == (
        "gooigi-Foo-1234",
        "pkg.Foo:abcdef012345",
    )
    # Workflow ID containing colons + run_id
    assert _parse_lease_id(f"team:daily:wf:{run_uid}:pkg.Foo:abcdef012345#w2") == (
        "team:daily:wf",
        "pkg.Foo:abcdef012345",
    )
    # Legacy format without run_id
    assert _parse_lease_id("gooigi-Foo-1234:pkg.Foo:abcdef012345#w0") == (
        "gooigi-Foo-1234",
        "pkg.Foo:abcdef012345",
    )


@dataclass(frozen=True)
class UiLogicalDateTask(Task):
    work_dir: str
    run_date: date = date(2000, 1, 1)

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/ld_{self.run_date.isoformat()}.txt")

    def run(self) -> None:
        self.output().write_text(self.run_date.isoformat())


async def test_ui_rerun_preserves_logical_date_and_validates_params_override(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-ld-q-{run_key}"
    wf_id = f"gooigi-ui-ld-{run_key}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(
            transport=transport,
            base_url="http://test",
            headers={"X-Gooigi-Request": "1"},
        ) as http,
    ):
        task = UiLogicalDateTask(work_dir=str(tmp_path))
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
        await handle.result()

        # 1. Rerun without params_override preserves the original run's logical date
        #    and clears logical_date_param so _inject_logical_date() won't overwrite it.
        rr_same = await http.post("/api/runs/rerun", params={"workflow_id": wf_id})
        assert rr_same.status_code == 201
        same_wf_id = rr_same.json()["workflow_id"]
        same_handle = temporal_env.client.get_workflow_handle_for(
            DAGWorkflow.run, same_wf_id
        )
        await same_handle.result()
        history = await same_handle.fetch_history()
        started_ev = next(
            ev
            for ev in history.events
            if ev.WhichOneof("attributes")
            == "workflow_execution_started_event_attributes"
        )
        decoded = await temporal_env.client.data_converter.decode(
            list(started_ev.workflow_execution_started_event_attributes.input.payloads)
        )
        assert decoded[0]["logical_date_param"] is None
        assert decoded[0]["root"]["params"]["run_date"] != "2000-01-01"

        # 2. Rerun with explicit params_override uses the overridden date (not today!)
        rr_override = await http.post(
            "/api/runs/rerun",
            params={"workflow_id": wf_id},
            json={"params": {"work_dir": str(tmp_path), "run_date": "2024-07-04"}},
        )
        assert rr_override.status_code == 201
        ov_handle = temporal_env.client.get_workflow_handle_for(
            DAGWorkflow.run, rr_override.json()["workflow_id"]
        )
        await ov_handle.result()
        assert (tmp_path / "ld_2024-07-04.txt").read_text() == "2024-07-04"

        # 3. Rerun with invalid param type is rejected with 400 before scheduling
        rr_bad = await http.post(
            "/api/runs/rerun",
            params={"workflow_id": wf_id},
            json={"params": {"work_dir": str(tmp_path), "run_date": "not-a-date"}},
        )
        assert rr_bad.status_code == 400


async def test_ui_truncated_history_overlays_final_summary() -> None:
    from unittest.mock import AsyncMock

    from temporalio.client import WorkflowExecutionStatus

    from gooigi.models import (
        DAGSnapshot,
        ExecutionSummary,
        TaskNodeSnapshot,
        TaskOutcome,
        TaskStatus,
    )
    from gooigi.ui.service import GooigiInspector

    inspector = GooigiInspector(_make_fake_ui_client())
    partial = DAGSnapshot(
        root_task_id="m.Root:111",
        nodes={
            "m.Root:111": TaskNodeSnapshot(
                task_id="m.Root:111",
                label="Root()",
                class_name="Root",
                module="m",
                status=TaskStatus.RUNNING,
            )
        },
        edges=[],
    )
    final_summary = ExecutionSummary(
        root_task_id="m.Root:111",
        outcomes={
            "m.Root:111": TaskOutcome(
                task_id="m.Root:111", status=TaskStatus.SUCCEEDED
            ),
            "m.LateLeaf:222": TaskOutcome(
                task_id="m.LateLeaf:222", status=TaskStatus.SUCCEEDED
            ),
        },
    )
    inspector._reconstruct_snapshot_from_history = AsyncMock(  # type: ignore[method-assign]
        return_value=(partial, True)
    )
    fake_handle = MagicMock()
    fake_handle.result = AsyncMock(return_value=final_summary)

    snap, source, err, truncated = await inspector._load_snapshot(
        fake_handle,
        "wf-trunc",
        "run-1",
        WorkflowExecutionStatus.COMPLETED,
        "default",
    )
    assert source == "history"
    assert err is None
    assert truncated is True
    assert snap.nodes["m.Root:111"].status == TaskStatus.SUCCEEDED
    assert snap.nodes["m.LateLeaf:222"].status == TaskStatus.SUCCEEDED


def test_ui_exports_create_ui_app_from_config() -> None:
    assert callable(create_ui_app_from_config)
    app = create_ui_app_from_config(target_host="localhost:7233", read_only=True)
    assert app is not None


async def test_ui_ready_endpoint_reports_temporal_connectivity() -> None:
    ok_client = MagicMock()
    ok_client.namespace = "default"
    ok_client.service_client = MagicMock()
    ok_client.service_client.check_health = AsyncMock(return_value=True)

    ok_app = create_ui_app(ok_client, read_only=True)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=ok_app), base_url="http://testserver"
    ) as client:
        resp = await client.get("/api/ready")
        assert resp.status_code == 200
        assert resp.json()["status"] == "ready"

    bad_client = MagicMock()
    bad_client.namespace = "default"
    bad_client.service_client = MagicMock()
    bad_client.service_client.check_health = AsyncMock(
        side_effect=RuntimeError("connection refused")
    )

    bad_app = create_ui_app(bad_client, read_only=True)
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=bad_app), base_url="http://testserver"
    ) as client:
        resp = await client.get("/api/ready")
        assert resp.status_code == 503
        assert resp.json()["status"] == "unavailable"


async def test_ui_inspector_rejects_non_dag_workflow_and_preserves_lease_ttl() -> None:
    from gooigi.ui.service import GooigiInspector, _coerce_resource_state

    fake_desc = MagicMock(workflow_type="ResourceManagerWorkflow")
    fake_handle = MagicMock()
    fake_handle.describe = AsyncMock(return_value=fake_desc)
    fake_client = MagicMock()
    fake_client.get_workflow_handle.return_value = fake_handle

    inspector = GooigiInspector(fake_client)
    with pytest.raises(ValueError, match="expected 'DAGWorkflow'"):
        await inspector.get_run_detail("gooigi-resource-manager")

    coerced = _coerce_resource_state(
        {
            "capacity": {"gpu": 2},
            "leases": {"wf1:task1": {"gpu": 1}},
            "waiters": {},
            "lease_ttl_seconds": 900.0,
            "lease_expires_at": {"wf1:task1": 1234567890.5},
        }
    )
    assert coerced.lease_ttl_seconds == 900.0
    assert coerced.lease_expires_at == {"wf1:task1": 1234567890.5}


async def test_rerun_run_preserves_resolve_root_spec_and_root_config_override() -> None:
    from gooigi.ui.service import GooigiInspector

    started_cfg: dict[str, Any] = {
        "root": {
            "module": "remote.pipelines",
            "class_name": "RemoteTask",
            "params": {"date": "2026-01-15"},
            "config": {"task_queue": "gpu"},
            "insignificant_params": [],
        },
        "resource_manager_id": "resource-manager",
        "fail_workflow_on_task_error": True,
        "max_attempts": 2,
        "resolve_root_spec": True,
        "root_config_override": {"task_queue": "gpu", "max_attempts": 3},
    }

    fake_event = MagicMock()
    fake_event.WhichOneof.return_value = "workflow_execution_started_event_attributes"
    fake_event.workflow_execution_started_event_attributes.input.payloads = [
        MagicMock()
    ]
    fake_event.workflow_execution_started_event_attributes.HasField.return_value = False
    fake_event.HasField.return_value = False

    async def _fake_history_events(*args: Any, **kwargs: Any) -> Any:
        yield fake_event

    fake_desc = MagicMock(workflow_type="DAGWorkflow", task_queue="default")
    fake_handle = MagicMock()
    fake_handle.describe = AsyncMock(return_value=fake_desc)
    fake_handle.fetch_history_events = _fake_history_events

    fake_client = MagicMock()
    fake_client.get_workflow_handle.return_value = fake_handle
    fake_client.data_converter.decode = AsyncMock(return_value=[started_cfg])

    started_handle = MagicMock(id="gooigi-RemoteTask-new", result_run_id="run-new")

    inspector = GooigiInspector(fake_client)
    with patch(
        "gooigi.ui.service.start_dag_workflow",
        new_callable=AsyncMock,
        return_value=started_handle,
    ) as mock_start:
        result = await inspector.rerun_run("gooigi-RemoteTask-orig")
        assert result["workflow_id"] == "gooigi-RemoteTask-new"
        assert mock_start.await_args is not None
        dag_input = mock_start.await_args.args[1]
        assert dag_input.resolve_root_spec is True
        assert dag_input.root_config_override == {
            "task_queue": "gpu",
            "max_attempts": 3,
        }


async def test_ui_app_js_sends_gooigi_header_on_get_and_inspect_succeeds() -> None:
    js_path = (
        Path(__file__).resolve().parents[1]
        / "src"
        / "gooigi"
        / "ui"
        / "static"
        / "app.js"
    )
    js = js_path.read_text(encoding="utf-8")

    # fetchJson must attach X-Gooigi-Request unconditionally (including GET requests
    # like /api/tasks/inspect) rather than gating it on method !== 'GET'.
    assert "'X-Gooigi-Request': '1'" in js
    assert "method !== 'GET'" not in js
    assert "/api/tasks/inspect?spec=" in js

    app = create_ui_app(_make_fake_ui_client(), read_only=False)
    spec_str = f"{UiAllowlistLeaf.__module__}:{UiAllowlistLeaf.__name__}"
    async with httpx.AsyncClient(
        transport=httpx.ASGITransport(app=app),
        base_url="http://testserver",
    ) as client:
        no_hdr = await client.get("/api/tasks/inspect", params={"spec": spec_str})
        assert no_hdr.status_code == 403

        with_hdr = await client.get(
            "/api/tasks/inspect",
            params={"spec": spec_str},
            headers={"X-Gooigi-Request": "1"},
        )
        assert with_hdr.status_code == 200
        assert with_hdr.json()["class_name"] == "UiAllowlistLeaf"


async def test_list_runs_page_decodes_memos_concurrently_and_preserves_order() -> None:
    from temporalio.client import WorkflowExecutionStatus

    from gooigi.ui.service import GooigiInspector

    in_flight = 0
    peak_in_flight = 0

    class _FakeWf:
        def __init__(self, idx: int) -> None:
            self.id = f"wf-{idx}"
            self.run_id = f"run-{idx}"
            self.status = WorkflowExecutionStatus.COMPLETED
            self.task_queue = "default"
            self.start_time = datetime(2026, 1, 15, 12, idx, tzinfo=UTC)
            self.close_time = datetime(2026, 1, 15, 12, idx, 10, tzinfo=UTC)
            self.execution_time = self.start_time
            self.history_length = 12

        async def memo(self) -> dict[str, Any]:
            nonlocal in_flight, peak_in_flight
            in_flight += 1
            peak_in_flight = max(peak_in_flight, in_flight)
            await asyncio.sleep(0.02)
            in_flight -= 1
            return {"gooigi_root": f"summary-{self.id}"}

    class _FakePage:
        def __init__(self) -> None:
            self.current_page = [_FakeWf(i) for i in range(6)]
            self.next_page_token = b""

        async def fetch_next_page(self, *, page_size: int = 50) -> None:
            return None

    fake_client = _make_fake_ui_client()
    fake_client.list_workflows.return_value = _FakePage()

    inspector = GooigiInspector(fake_client)
    runs, _ = await inspector.list_runs_page(limit=6)
    assert peak_in_flight > 1
    assert [r["workflow_id"] for r in runs] == [f"wf-{i}" for i in range(6)]
    assert [r["summary"] for r in runs] == [f"summary-wf-{i}" for i in range(6)]


def test_ensure_cwd_on_path_appends_and_respects_env_opt_out(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    import sys

    from gooigi.ui import introspect as introspect_mod
    from gooigi.ui.service import _ensure_cwd_on_path

    cwd_str = str(tmp_path)
    monkeypatch.chdir(tmp_path)
    monkeypatch.setattr(introspect_mod, "_CWD_ADDED", False)
    monkeypatch.setattr(sys, "path", ["/existing/first", "/existing/second"])
    monkeypatch.delenv("GOOIGI_NO_CWD_IMPORT", raising=False)

    _ensure_cwd_on_path()
    assert sys.path == ["/existing/first", "/existing/second", cwd_str]

    # Opt-out via env var leaves sys.path untouched
    monkeypatch.setattr(introspect_mod, "_CWD_ADDED", False)
    monkeypatch.setattr(sys, "path", ["/existing/first"])
    monkeypatch.setenv("GOOIGI_NO_CWD_IMPORT", "1")
    _ensure_cwd_on_path()
    assert sys.path == ["/existing/first"]

    # Opt-out via parameter leaves sys.path untouched
    monkeypatch.setattr(introspect_mod, "_CWD_ADDED", False)
    monkeypatch.delenv("GOOIGI_NO_CWD_IMPORT", raising=False)
    _ensure_cwd_on_path(allow_cwd_import=False)
    assert sys.path == ["/existing/first"]
