"""Unit tests for `LocalTarget`, `LuigiTask`, `TaskSpec`, and `ExecutionSummary`."""

from __future__ import annotations

from dataclasses import dataclass
from pathlib import Path

import pytest

from temporal_luigi import (
    ExecutionSummary,
    LocalTarget,
    LuigiTask,
    TaskConfig,
    TaskOutcome,
    TaskSpec,
    TaskStatus,
    format_execution_summary,
)


class PlainTask(LuigiTask):
    """Non-dataclass `LuigiTask` subclass to test fallback serialization."""

    def __init__(self, label: str, count: int = 1) -> None:
        self.label = label
        self.count = count


@dataclass(frozen=True)
class MetadataTask(LuigiTask):
    name: str
    version: str = "user-param-v99"  # User param no longer collides with TaskConfig!
    config = TaskConfig(
        task_queue="gpu",
        resources={"gpu": 1},
        version="2",
        max_attempts=4,
    )


class NotATask:
    pass


def test_local_target_open_read_write_creates_parents(tmp_path: Path) -> None:
    nested = tmp_path / "a" / "b" / "out.txt"
    target = LocalTarget(str(nested))
    assert not target.exists()

    with target.open("w", encoding="utf-8") as fh:
        fh.write("hello")

    assert target.exists()
    assert target.read_text() == "hello"

    nested2 = tmp_path / "c" / "d" / "out2.txt"
    target2 = LocalTarget(str(nested2))
    written = target2.write_text("world")
    assert written == 5
    assert target2.read_text() == "world"


def test_luigi_task_defaults() -> None:
    task = LuigiTask()
    assert task.config == TaskConfig()
    assert task.config.task_queue == "default"
    assert task.config.resources == {}
    assert task.config.version is None
    assert task.requires() == []
    assert task.output() is None
    assert task.complete() is False
    assert task.run() is None


def test_task_spec_roundtrip_dataclass_and_metadata() -> None:
    task = MetadataTask(name="train")
    spec = TaskSpec.from_task(task)
    assert spec.params == {"name": "train", "version": "user-param-v99"}
    assert spec.config.task_queue == "gpu"
    assert spec.config.resources == {"gpu": 1}
    assert spec.config.version == "2"
    assert spec.config.max_attempts == 4

    reconstructed = spec.instantiate()
    assert reconstructed == task


def test_task_spec_roundtrip_non_dataclass() -> None:
    task = PlainTask(label="batch", count=3)
    spec = TaskSpec.from_task(task)
    assert spec.params == {"label": "batch", "count": 3}

    reconstructed = spec.instantiate()
    assert isinstance(reconstructed, PlainTask)
    assert reconstructed.label == "batch"
    assert reconstructed.count == 3


def test_task_spec_rejects_non_luigi_task() -> None:
    spec = TaskSpec(module=NotATask.__module__, class_name=NotATask.__name__)
    with pytest.raises(TypeError, match="is not a LuigiTask subclass"):
        spec.instantiate()


def test_task_spec_task_id_deterministic_and_display_name() -> None:
    spec_a = TaskSpec(module="pkg.mod", class_name="MyTask", params={"b": 2, "a": 1})
    spec_b = TaskSpec(module="pkg.mod", class_name="MyTask", params={"a": 1, "b": 2})
    assert spec_a.task_id() == spec_b.task_id()
    assert spec_a.display_name() == "MyTask(a=1, b=2)"

    no_params = TaskSpec(module="pkg.mod", class_name="Empty")
    assert no_params.display_name() == "Empty()"

    long_spec = TaskSpec(
        module="pkg.mod",
        class_name="VeryLongTask",
        params={"payload": "x" * 100},
    )
    truncated = long_spec.display_name(max_len=30)
    assert len(truncated) == 30
    assert truncated.endswith("…")


def test_execution_summary_singular_and_pending_formatting() -> None:
    summary = ExecutionSummary(
        root_task_id="mod.Single:123",
        outcomes={
            "mod.Single:123": TaskOutcome(
                task_id="mod.Single:123", status=TaskStatus.PENDING
            )
        },
    )
    text = format_execution_summary(summary)
    assert "Scheduled 1 task of which:" in text
    assert "* 1 PENDING:" in text
    assert "still in flight" in text
    assert summary.counts()[TaskStatus.PENDING] == 1
    assert summary.succeeded()
