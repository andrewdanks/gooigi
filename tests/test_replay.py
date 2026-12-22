"""Temporal Replayer determinism tests for DAGWorkflow and ResourceManagerWorkflow.

These tests replay recorded production-representative workflow histories through
Temporal's ``Replayer`` on every CI run to catch accidental non-deterministic
control-flow changes before they break live namespaces.
"""

from __future__ import annotations

from pathlib import Path

from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from gooigi.resources import ResourceManagerWorkflow
from gooigi.workflow import DAGWorkflow

_HISTORIES_DIR = Path(__file__).parent / "histories"


async def test_replay_dag_workflow_history() -> None:
    history_path = _HISTORIES_DIR / "dag_workflow_v0_2_0.json"
    assert history_path.exists(), f"Missing recorded history: {history_path}"
    history = WorkflowHistory.from_json(
        "replay-dag", history_path.read_text(encoding="utf-8")
    )
    replayer = Replayer(workflows=[DAGWorkflow])
    await replayer.replay_workflow(history)


async def test_replay_resource_manager_workflow_history() -> None:
    history_path = _HISTORIES_DIR / "resource_manager_workflow_v0_2_0.json"
    assert history_path.exists(), f"Missing recorded history: {history_path}"
    history = WorkflowHistory.from_json(
        "replay-rm", history_path.read_text(encoding="utf-8")
    )
    replayer = Replayer(workflows=[ResourceManagerWorkflow])
    await replayer.replay_workflow(history)
