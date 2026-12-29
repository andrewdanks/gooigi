"""Temporal Replayer determinism tests for DAGWorkflow, ResourceManagerWorkflow, and BackfillWorkflow.

These tests replay recorded production-representative workflow histories through
Temporal's ``Replayer`` on every CI run to catch accidental non-deterministic
control-flow changes before they break live namespaces.
"""

from __future__ import annotations

from pathlib import Path

import pytest
from temporalio.client import WorkflowHistory
from temporalio.worker import Replayer

from gooigi.backfill import BackfillWorkflow
from gooigi.resources import ResourceManagerWorkflow
from gooigi.workflow import DAGWorkflow

_HISTORIES_DIR = Path(__file__).parent / "histories"


@pytest.mark.parametrize(
    "filename",
    [
        "dag_workflow_v0_3_0.json",
    ],
)
async def test_replay_dag_workflow_history(filename: str) -> None:
    history_path = _HISTORIES_DIR / filename
    assert history_path.exists(), f"Missing recorded history: {history_path}"
    history = WorkflowHistory.from_json(
        f"replay-{filename}", history_path.read_text(encoding="utf-8")
    )
    replayer = Replayer(workflows=[DAGWorkflow])
    await replayer.replay_workflow(history)


@pytest.mark.parametrize(
    "filename",
    [
        "resource_manager_workflow_v0_3_0.json",
    ],
)
async def test_replay_resource_manager_workflow_history(filename: str) -> None:
    history_path = _HISTORIES_DIR / filename
    assert history_path.exists(), f"Missing recorded history: {history_path}"
    history = WorkflowHistory.from_json(
        f"replay-{filename}", history_path.read_text(encoding="utf-8")
    )
    replayer = Replayer(workflows=[ResourceManagerWorkflow])
    await replayer.replay_workflow(history)


async def test_replay_backfill_workflow_history() -> None:
    history_path = _HISTORIES_DIR / "backfill_workflow_v0_3_0.json"
    assert history_path.exists(), f"Missing recorded history: {history_path}"
    history = WorkflowHistory.from_json(
        "rec-bf-v030", history_path.read_text(encoding="utf-8")
    )
    replayer = Replayer(workflows=[BackfillWorkflow])
    await replayer.replay_workflow(history)
