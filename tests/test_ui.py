"""End-to-end and API tests for the optional Temporal-Luigi Web UI."""

from __future__ import annotations

import asyncio
from collections.abc import Generator
from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from enum import StrEnum
from pathlib import Path
import threading
from typing import Literal
import uuid

import httpx
import pytest
from temporalio.client import WorkflowFailureError
from temporalio.testing import WorkflowEnvironment

from temporal_luigi import (
    DAGRunInput,
    LocalTarget,
    LuigiDAGWorkflow,
    LuigiTask,
    TaskConfig,
    TaskSpec,
    create_worker,
    ensure_resource_manager,
    run_task,
)
from temporal_luigi.cli import build_ui_parser, main
from temporal_luigi.ui import create_ui_app

_GATES: dict[str, threading.Event] = {}
_REACHED: dict[str, threading.Event] = {}


def _gate(key: str) -> threading.Event:
    return _GATES.setdefault(key, threading.Event())


def _reached(key: str) -> threading.Event:
    return _REACHED.setdefault(key, threading.Event())


@dataclass(frozen=True)
class UiLeafTask(LuigiTask):
    name: str
    work_dir: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(version="1"))

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/leaf_{self.name}.txt")

    def run(self) -> None:
        self.output().write_text(f"leaf:{self.name}")


@dataclass(frozen=True)
class UiDynamicChild(LuigiTask):
    shard: str
    work_dir: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/dyn_{self.shard}.txt")

    def run(self) -> None:
        self.output().write_text(f"dyn:{self.shard}")


@dataclass(frozen=True)
class UiRootTask(LuigiTask):
    work_dir: str
    config: TaskConfig = field(default_factory=lambda: TaskConfig(version="1"))

    def requires(self) -> list[LuigiTask]:
        return [
            UiLeafTask(name="a", work_dir=self.work_dir),
            UiLeafTask(name="b", work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/root.txt")

    def run(self) -> Generator[LuigiTask, LocalTarget, None]:
        dyn_out = yield UiDynamicChild(shard="s1", work_dir=self.work_dir)
        self.output().write_text(dyn_out.read_text())


@dataclass(frozen=True)
class UiProgressTask(LuigiTask):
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
class UiGpuWorkerTask(LuigiTask):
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
class UiParallelGpuRoot(LuigiTask):
    gate_key: str
    work_dir: str

    def requires(self) -> list[LuigiTask]:
        return [
            UiGpuWorkerTask(slot=0, gate_key=self.gate_key, work_dir=self.work_dir),
            UiGpuWorkerTask(slot=1, gate_key=self.gate_key, work_dir=self.work_dir),
        ]

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/gpu_root.txt")

    def run(self) -> None:
        self.output().write_text("all-gpu-done")


@dataclass(frozen=True)
class UiFailTask(LuigiTask):
    reason: str = "ui-failure"

    def run(self) -> None:
        raise RuntimeError(self.reason)


@dataclass(frozen=True)
class UiTypedInspectTask(LuigiTask):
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
            version="2",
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
class UiFlakyLeaf(LuigiTask):
    work_dir: str
    marker_file: str

    def output(self) -> LocalTarget:
        return LocalTarget(f"{self.work_dir}/flaky_leaf.txt")

    def run(self) -> None:
        if not Path(self.marker_file).exists():
            raise RuntimeError("transient-upstream-outage")
        self.output().write_text("recovered")


@dataclass(frozen=True)
class UiRerunRoot(LuigiTask):
    work_dir: str
    marker_file: str

    def requires(self) -> list[LuigiTask]:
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
class UiRichTypedTask(LuigiTask):
    """Richly typed sample task with date, datetime, time, timedelta, enum, and Path."""

    work_dir: Path
    run_date: date = date(2026, 1, 15)
    started_at: datetime | None = None
    cutoff: time = time(9, 30, 0)
    window: timedelta = timedelta(minutes=45)
    env: UiEnv = UiEnv.DEV
    mode: Literal["fast", "safe"] = "fast"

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
        assert isinstance(self.cutoff, time)
        assert isinstance(self.window, timedelta)
        assert isinstance(self.env, UiEnv)
        self.output().write_json(
            {
                "run_date": self.run_date.isoformat(),
                "started_at": self.started_at.astimezone(UTC).isoformat()
                if self.started_at
                else None,
                "cutoff": self.cutoff.isoformat(),
                "window_seconds": self.window.total_seconds(),
                "env": self.env.value,
                "mode": self.mode,
            }
        )


class _NotATask:
    pass


async def test_ui_health_index_and_completed_dag_snapshot(
    temporal_env: WorkflowEnvironment, tmp_path: Path
) -> None:
    run_key = uuid.uuid4().hex[:8]
    queue = f"ui-dag-q-{run_key}"
    wf_id = f"luigi-ui-dag-{run_key}"

    app = create_ui_app(temporal_env.client, target_host="local-test")
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
    ):
        # Root HTML & health endpoints
        idx = await http.get("/")
        assert idx.status_code == 200
        assert "Temporal-Luigi" in idx.text

        health = await http.get("/api/health")
        assert health.status_code == 200
        assert health.json()["status"] == "ok"
        assert health.json()["target_host"] == "local-test"

        # Execute a DAG with static deps, dynamic yield, and versioning
        root = UiRootTask(work_dir=str(tmp_path))
        summary = await run_task(
            temporal_env.client,
            root,
            task_queue=queue,
            workflow_id=wf_id,
        )
        assert summary.succeeded()

        # Poll visibility until the workflow appears in list_runs
        found = None
        for _ in range(30):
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
        detail_resp = await http.get(f"/api/runs/{wf_id}")
        assert detail_resp.status_code == 200
        detail = detail_resp.json()
        assert detail["workflow_id"] == wf_id
        assert detail["query_source"] == "history"
        assert detail["total_tasks"] == 4
        assert detail["counts"]["SUCCEEDED"] == 4
        assert "===== Luigi Execution Summary =====" in detail["summary_ascii"]

        root_id = TaskSpec.from_task(root).task_id()
        dyn_id = TaskSpec.from_task(
            UiDynamicChild(shard="s1", work_dir=str(tmp_path))
        ).task_id()
        assert detail["root_task_id"] == root_id
        assert detail["nodes"][root_id]["effective_version"] is not None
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
    wf_id = f"luigi-ui-live-{run_key}"
    gate_key = f"prog-{run_key}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(
            temporal_env.client,
            task_queue=queue,
            heartbeat_interval_seconds=0.1,
        ),
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
    ):
        gate_cancel = f"cancel-{run_key}"
        try:
            task = UiProgressTask(gate_key=gate_key, work_dir=str(tmp_path))
            task_id = TaskSpec.from_task(task).task_id()
            handle = await temporal_env.client.start_workflow(
                LuigiDAGWorkflow.run,
                DAGRunInput(root=TaskSpec.from_task(task)),
                id=wf_id,
                task_queue=queue,
            )

            # Wait until task has emitted progress + checkpoint heartbeats
            assert await asyncio.to_thread(_reached(gate_key).wait, 10.0)

            live_node = None
            for _ in range(40):
                resp = await http.get(f"/api/runs/{wf_id}")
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
            wf_cancel = f"luigi-ui-cancel-{run_key}"
            cancel_task = UiProgressTask(gate_key=gate_cancel, work_dir=str(tmp_path))
            cancel_handle = await temporal_env.client.start_workflow(
                LuigiDAGWorkflow.run,
                DAGRunInput(root=TaskSpec.from_task(cancel_task)),
                id=wf_cancel,
                task_queue=queue,
            )
            assert await asyncio.to_thread(_reached(gate_cancel).wait, 10.0)
            cancel_resp = await http.post(f"/api/runs/{wf_cancel}/cancel")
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
    wf_id = f"luigi-ui-gpu-{run_key}"
    gate_key = f"gpu-{run_key}"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(
            temporal_env.client,
            task_queue=queue,
            heartbeat_interval_seconds=0.1,
        ),
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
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
                LuigiDAGWorkflow.run,
                DAGRunInput(
                    root=TaskSpec.from_task(root),
                    resource_manager_id=rm_id,
                ),
                id=wf_id,
                task_queue=queue,
            )

            # Wait until 1 task holds the gpu lease and the sibling is queued as a waiter
            rm_entry = None
            for _ in range(50):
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
            dag_resp = await http.get(f"/api/runs/{wf_id}")
            assert dag_resp.status_code == 200
            waiting_nodes = [
                n
                for n in dag_resp.json()["nodes"].values()
                if n.get("live") and n["live"].get("waiting_for_resources")
            ]
            assert len(waiting_nodes) == 1

            # Dynamically increase gpu capacity from 1 -> 2 via the UI API to unblock the waiter!
            cap_resp = await http.post(
                f"/api/resources/{rm_id}/capacity",
                json={"capacity": {"gpu": 2}},
            )
            assert cap_resp.status_code == 200

            # Wait until both slots are running concurrently (0 waiters, 2 active leases)
            both_running = False
            for _ in range(40):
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
    wf_id = f"luigi-ui-fail-{run_key}"

    # Run a failing workflow, then stop the worker so UI must fall back to error details
    async with create_worker(temporal_env.client, task_queue=queue):
        with pytest.raises(WorkflowFailureError):
            await run_task(
                temporal_env.client,
                UiFailTask(reason="disk-full"),
                task_queue=queue,
                workflow_id=wf_id,
            )

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)
    async with httpx.AsyncClient(transport=transport, base_url="http://test") as http:
        # Failed workflow with no active worker reconstructs full details from history
        failed_resp = await http.get(f"/api/runs/{wf_id}")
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
        missing = await http.get("/api/runs/does-not-exist-xyz")
        assert missing.status_code == 404

        # 400 on bad query params / payloads
        assert (await http.get("/api/runs", params={"limit": "abc"})).status_code == 400
        assert (
            await http.get("/api/runs", params={"status": "BOGUS"})
        ).status_code == 400
        assert (
            await http.post(
                "/api/resources/rm-none/capacity",
                json={"capacity": {"db": -1}},
            )
        ).status_code == 400
        assert (
            await http.post("/api/resources/rm-none/capacity", json={"bad": 1})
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
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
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
        assert info["default_config"]["version"] == "2"

        # 2. Inspect remote/nonexistent module returns importable=False cleanly
        remote = await http.get(
            "/api/tasks/inspect", params={"spec": "nonexistent.pkg:RemoteJob"}
        )
        assert remote.status_code == 200
        assert remote.json()["importable"] is False
        assert remote.json()["fields"] == []

        # 3. Inspect non-LuigiTask or malformed spec returns 400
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
        trig = await http.post(
            "/api/runs/trigger",
            json={
                "task": spec_str,
                "params": {"work_dir": str(tmp_path), "count": 9, "dry_run": True},
                "task_queue": queue,
                "max_attempts": 1,
            },
        )
        assert trig.status_code == 201
        trig_data = trig.json()
        assert trig_data["instantiated_locally"] is True
        assert trig_data["workflow_id"].startswith("luigi-UiTypedInspectTask-")

        # Note: UiTypedInspectTask.config.task_queue is "analytics", so start an
        # activity worker on "analytics" or test with a default-queue task too:
        async with create_worker(
            temporal_env.client, task_queue="analytics", include_workflows=False
        ):
            handle = temporal_env.client.get_workflow_handle_for(
                LuigiDAGWorkflow.run, trig_data["workflow_id"]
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
    wf_id = f"luigi-ui-rerun-{run_key}"
    marker = tmp_path / "ready.flag"

    app = create_ui_app(temporal_env.client)
    transport = httpx.ASGITransport(app=app)

    async with (
        create_worker(temporal_env.client, task_queue=queue),
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
    ):
        root = UiRerunRoot(work_dir=str(tmp_path), marker_file=str(marker))
        with pytest.raises(WorkflowFailureError):
            await run_task(
                temporal_env.client,
                root,
                task_queue=queue,
                workflow_id=wf_id,
            )

        # Fix the transient outage and trigger one-click re-run via UI API
        marker.write_text("ok")
        rerun_resp = await http.post(f"/api/runs/{wf_id}/rerun")
        assert rerun_resp.status_code == 201
        rerun_data = rerun_resp.json()
        new_wf_id = rerun_data["workflow_id"]
        assert new_wf_id != wf_id
        assert rerun_data["source_workflow_id"] == wf_id

        new_handle = temporal_env.client.get_workflow_handle_for(
            LuigiDAGWorkflow.run, new_wf_id
        )
        summary = await new_handle.result()
        assert summary.succeeded()

        # Stable leaf was pruned as ALREADY_DONE; flaky leaf + root succeeded!
        detail_resp = await http.get(f"/api/runs/{new_wf_id}")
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
        httpx.AsyncClient(transport=transport, base_url="http://test") as http,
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

        assert by_name["cutoff"]["input_type"] == "time"
        assert by_name["cutoff"]["default"] == "09:30:00"

        assert by_name["window"]["input_type"] == "timedelta"
        assert by_name["window"]["default"] == 2700.0

        assert by_name["env"]["input_type"] == "enum"
        assert by_name["env"]["choices"] == ["dev", "prod"]
        assert by_name["env"]["default"] == "dev"

        assert by_name["mode"]["input_type"] == "enum"
        assert by_name["mode"]["choices"] == ["fast", "safe"]
        assert by_name["mode"]["default"] == "fast"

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
                    "window": "PT1H",
                    "env": "prod",
                    "mode": "safe",
                },
                "task_queue": queue,
            },
        )
        assert trig.status_code == 201
        wf_id = trig.json()["workflow_id"]

        handle = temporal_env.client.get_workflow_handle_for(
            LuigiDAGWorkflow.run, wf_id
        )
        summary = await handle.result()
        assert summary.succeeded()

        out = tmp_path / "rich_2026-02-20_prod.json"
        assert out.exists()
        text = out.read_text()
        assert '"run_date": "2026-02-20"' in text
        assert '"started_at": "2026-02-20T14:00:00+00:00"' in text
        assert '"window_seconds": 3600.0' in text
        assert '"env": "prod"' in text
        assert '"mode": "safe"' in text
