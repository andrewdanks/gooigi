"""Unit tests for `LocalTarget`, `LuigiTask`, `TaskSpec`, and `ExecutionSummary`."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, time, timedelta
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from pathlib import Path
from typing import Annotated, Any, ClassVar, Literal
from uuid import UUID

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
from temporal_luigi.codec import decode_param, encode_param, instantiate_task_class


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


class SampleEnv(StrEnum):
    DEV = "dev"
    PROD = "prod"


class Priority(IntEnum):
    LOW = 1
    HIGH = 2


class Color(Enum):
    RED = "red"
    BLUE = "blue"


@dataclass(frozen=True)
class WindowSpec:
    start: date
    duration: timedelta


@dataclass(frozen=True)
class RichTypedTask(LuigiTask):
    run_date: date
    started_at: datetime
    cutoff: time
    window: timedelta
    work_dir: Path
    job_id: UUID
    threshold: Decimal
    env: SampleEnv
    priority: Priority
    color: Color
    mode: Literal["full", "incremental"]
    nested: WindowSpec
    dates: list[date]
    pair: tuple[int, date]
    var_dates: tuple[date, ...]
    tags: frozenset[str]
    rates: dict[date, Decimal]
    optional_date: date | None = None
    flexible: date | str = "latest"
    id_or_label: int | str = 1
    annotated_date: Annotated[date, "meta"] = date(2026, 1, 1)
    computed: str = field(init=False, default="derived")


class TypedPlainTask(LuigiTask):
    def __init__(self, run_date: date, env: SampleEnv = SampleEnv.DEV) -> None:
        self.run_date = run_date
        self.env = env


class DuckPydanticPayload:
    """Minimal duck-typed stand-in for a Pydantic v2 BaseModel (zero dependency)."""

    def __init__(self, when: date, count: int) -> None:
        self.when = when
        self.count = count

    def model_dump(self, *, mode: str = "python") -> dict[str, Any]:
        assert mode == "json"
        return {"when": self.when.isoformat(), "count": self.count}

    @classmethod
    def model_validate(cls, data: Any) -> DuckPydanticPayload:
        return cls(when=date.fromisoformat(data["when"]), count=int(data["count"]))

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, DuckPydanticPayload)
            and self.when == other.when
            and self.count == other.count
        )


@dataclass(frozen=True)
class TaskWithDuckPydanticField(LuigiTask):
    payload: DuckPydanticPayload


class DuckPydanticTask(LuigiTask):
    """Minimal duck-typed Pydantic v2 BaseModel subclass of LuigiTask."""

    model_fields: ClassVar[dict[str, Any]] = {"run_date": object(), "count": object()}

    def __init__(self, run_date: date, count: int = 1) -> None:
        self.run_date = run_date
        self.count = count

    def model_dump(self, *, mode: str = "python") -> dict[str, Any]:
        assert mode == "json"
        return {"run_date": self.run_date.isoformat(), "count": self.count}

    @classmethod
    def model_validate(cls, data: Any) -> DuckPydanticTask:
        return cls(
            run_date=date.fromisoformat(data["run_date"]),
            count=int(data.get("count", 1)),
        )

    def __eq__(self, other: object) -> bool:
        return (
            isinstance(other, DuckPydanticTask)
            and self.run_date == other.run_date
            and self.count == other.count
        )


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


def test_task_spec_roundtrip_rich_stdlib_types() -> None:
    uid = UUID("12345678-1234-5678-1234-567812345678")
    task = RichTypedTask(
        run_date=date(2026, 1, 15),
        started_at=datetime(2026, 1, 15, 10, 30, 45, tzinfo=UTC),
        cutoff=time(23, 59, 30),
        window=timedelta(hours=1, minutes=30),
        work_dir=Path("/tmp/pipeline"),
        job_id=uid,
        threshold=Decimal("0.00125"),
        env=SampleEnv.PROD,
        priority=Priority.HIGH,
        color=Color.BLUE,
        mode="incremental",
        nested=WindowSpec(start=date(2026, 1, 1), duration=timedelta(days=7)),
        dates=[date(2026, 1, 1), date(2026, 1, 2)],
        pair=(42, date(2026, 2, 3)),
        var_dates=(date(2026, 3, 1), date(2026, 3, 2)),
        tags=frozenset({"beta", "alpha"}),
        rates={date(2026, 1, 15): Decimal("1.2345")},
        optional_date=date(2026, 1, 20),
        flexible=date(2026, 4, 1),
        id_or_label="custom-label",
        annotated_date=date(2026, 5, 1),
    )

    spec = TaskSpec.from_task(task)
    assert "computed" not in spec.params
    assert spec.params["run_date"] == "2026-01-15"
    assert spec.params["started_at"] == "2026-01-15T10:30:45+00:00"
    assert spec.params["cutoff"] == "23:59:30"
    assert spec.params["window"] == 5400.0
    assert spec.params["work_dir"] == "/tmp/pipeline"
    assert spec.params["job_id"] == str(uid)
    assert spec.params["threshold"] == "0.00125"
    assert spec.params["env"] == "prod"
    assert spec.params["priority"] == 2
    assert spec.params["color"] == "blue"
    assert spec.params["tags"] == ["alpha", "beta"]
    assert spec.params["nested"] == {"start": "2026-01-01", "duration": 604800.0}
    assert spec.params["rates"] == {"2026-01-15": "1.2345"}

    # Canonical task_id succeeds and is deterministic regardless of frozenset order
    other_task = RichTypedTask(
        run_date=date(2026, 1, 15),
        started_at=datetime(2026, 1, 15, 10, 30, 45, tzinfo=UTC),
        cutoff=time(23, 59, 30),
        window=timedelta(hours=1, minutes=30),
        work_dir=Path("/tmp/pipeline"),
        job_id=uid,
        threshold=Decimal("0.00125"),
        env=SampleEnv.PROD,
        priority=Priority.HIGH,
        color=Color.BLUE,
        mode="incremental",
        nested=WindowSpec(start=date(2026, 1, 1), duration=timedelta(days=7)),
        dates=[date(2026, 1, 1), date(2026, 1, 2)],
        pair=(42, date(2026, 2, 3)),
        var_dates=(date(2026, 3, 1), date(2026, 3, 2)),
        tags=frozenset({"alpha", "beta"}),
        rates={date(2026, 1, 15): Decimal("1.2345")},
        optional_date=date(2026, 1, 20),
        flexible=date(2026, 4, 1),
        id_or_label="custom-label",
        annotated_date=date(2026, 5, 1),
    )
    assert spec.task_id() == TaskSpec.from_task(other_task).task_id()

    reconstructed = spec.instantiate()
    assert reconstructed == task
    assert isinstance(reconstructed, RichTypedTask)
    assert reconstructed.run_date == date(2026, 1, 15)
    assert reconstructed.started_at == datetime(2026, 1, 15, 10, 30, 45, tzinfo=UTC)
    assert reconstructed.nested == WindowSpec(
        start=date(2026, 1, 1), duration=timedelta(days=7)
    )


def test_task_spec_roundtrip_typed_plain_and_duck_pydantic() -> None:
    plain = TypedPlainTask(run_date=date(2026, 6, 1), env=SampleEnv.PROD)
    plain_spec = TaskSpec.from_task(plain)
    assert plain_spec.params == {"run_date": "2026-06-01", "env": "prod"}
    plain_back = plain_spec.instantiate()
    assert isinstance(plain_back, TypedPlainTask)
    assert plain_back.run_date == date(2026, 6, 1)
    assert plain_back.env is SampleEnv.PROD

    field_task = TaskWithDuckPydanticField(
        payload=DuckPydanticPayload(when=date(2026, 7, 4), count=9)
    )
    field_spec = TaskSpec.from_task(field_task)
    assert field_spec.params == {"payload": {"when": "2026-07-04", "count": 9}}
    assert field_spec.instantiate() == field_task

    model_task = DuckPydanticTask(run_date=date(2026, 8, 10), count=5)
    model_spec = TaskSpec.from_task(model_task)
    assert model_spec.params == {"run_date": "2026-08-10", "count": 5}
    assert model_spec.instantiate() == model_task


def test_codec_coercions_unions_and_error_handling() -> None:
    # ISO-8601 durations and numeric seconds for timedelta
    assert decode_param("PT1H30M", timedelta) == timedelta(hours=1, minutes=30)
    assert decode_param("-P1DT2H", timedelta) == -timedelta(days=1, hours=2)
    assert decode_param("45.5", timedelta) == timedelta(seconds=45.5)
    assert decode_param(90, timedelta) == timedelta(seconds=90)

    # Enum name fallback and Z-suffixed UTC datetime
    assert decode_param("PROD", SampleEnv) is SampleEnv.PROD
    assert decode_param("2026-01-15T10:30:00Z", datetime) == datetime(
        2026, 1, 15, 10, 30, 0, tzinfo=UTC
    )

    # Unions: `date | str` decodes ISO dates and preserves plain strings;
    # `int | str` keeps `"42"` as str and `42` as int.
    assert decode_param("2026-01-15", date | str) == date(2026, 1, 15)
    assert decode_param("latest", date | str) == "latest"
    assert decode_param("42", int | str) == "42"
    assert decode_param(42, int | str) == 42
    assert decode_param(None, date | None) is None

    # Strict primitive checks
    with pytest.raises(ValueError, match="Expected int"):
        decode_param(True, int)
    with pytest.raises(ValueError, match="Expected int"):
        decode_param(3.5, int)
    with pytest.raises(ValueError, match="Expected ISO-8601 date"):
        decode_param(datetime(2026, 1, 15, 12, 0), date)
    with pytest.raises(ValueError, match="Invalid value"):
        decode_param("staging", SampleEnv)
    with pytest.raises(ValueError, match="Expected one of"):
        decode_param("invalid", Literal["a", "b"])
    with pytest.raises(ValueError, match="Expected tuple of length 2"):
        decode_param([1], tuple[int, int])

    # Non-serializable object raises clear TypeError
    with pytest.raises(TypeError, match="is not serializable"):
        encode_param(object())

    # Helpful error message from instantiate_task_class
    with pytest.raises(ValueError, match="Invalid value for parameter 'run_date'"):
        instantiate_task_class(TypedPlainTask, {"run_date": "not-a-date"})
