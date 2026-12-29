"""Unit tests for `LocalTarget`, `Task`, `TaskSpec`, and `ExecutionSummary`."""

from __future__ import annotations

from dataclasses import dataclass, field
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal
from enum import Enum, IntEnum, StrEnum
from pathlib import Path
from typing import Any, Literal
from unittest.mock import patch
import uuid

import pytest

from gooigi import (
    ExecutionSummary,
    FsspecTarget,
    LocalTarget,
    Task,
    TaskConfig,
    TaskOutcome,
    TaskStatus,
    format_execution_summary,
    param,
)
from gooigi.codec import (
    apply_task_config_override,
    decode_param,
    encode_param,
    instantiate_task_class,
    instantiate_task_from_cli_params,
)
from gooigi.spec import TaskSpec
from gooigi.ui.service import inspect_task_spec


class PlainTask(Task):
    """Non-dataclass `Task` subclass to test fallback serialization."""

    def __init__(self, label: str, count: int = 1) -> None:
        self.label = label
        self.count = count


@dataclass(frozen=True)
class MetadataTask(Task):
    name: str
    version: str = "user-param-v99"  # User param no longer collides with TaskConfig!
    config = TaskConfig(
        task_queue="gpu",
        resources={"gpu": 1},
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
class RichTypedTask(Task):
    run_date: date
    started_at: datetime
    window: timedelta
    work_dir: Path
    env: SampleEnv
    priority: Priority
    color: Color
    nested: WindowSpec
    dates: list[date]
    pair: tuple[int, date]
    var_dates: tuple[date, ...]
    counts_by_date: dict[date, int]
    optional_date: date | None = None
    computed: str = field(init=False, default="derived")


class TypedPlainTask(Task):
    def __init__(self, run_date: date, env: SampleEnv = SampleEnv.DEV) -> None:
        self.run_date = run_date
        self.env = env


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
    task = Task()
    assert task.config == TaskConfig()
    assert task.config.task_queue is None
    assert task.config.resources == {}
    assert task.config.non_retryable_error_types == ()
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
    with pytest.raises(TypeError, match="is not a Task subclass"):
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
    assert "◌ Gooigi Run · PENDING" in text
    assert "1 total · 1 pending" in text
    assert "◌ Pending (1)" in text
    assert "mod.Single:123" in text
    assert summary.counts()[TaskStatus.PENDING] == 1
    assert summary.succeeded()


def test_task_spec_roundtrip_rich_stdlib_types() -> None:
    task = RichTypedTask(
        run_date=date(2026, 1, 15),
        started_at=datetime(2026, 1, 15, 10, 30, 45, tzinfo=UTC),
        window=timedelta(hours=1, minutes=30),
        work_dir=Path("/tmp/pipeline"),
        env=SampleEnv.PROD,
        priority=Priority.HIGH,
        color=Color.BLUE,
        nested=WindowSpec(start=date(2026, 1, 1), duration=timedelta(days=7)),
        dates=[date(2026, 1, 1), date(2026, 1, 2)],
        pair=(42, date(2026, 2, 3)),
        var_dates=(date(2026, 3, 1), date(2026, 3, 2)),
        counts_by_date={date(2026, 1, 15): 7},
        optional_date=date(2026, 1, 20),
    )

    spec = TaskSpec.from_task(task)
    assert "computed" not in spec.params
    assert spec.params["run_date"] == "2026-01-15"
    assert spec.params["started_at"] == "2026-01-15T10:30:45+00:00"
    assert spec.params["window"] == 5400.0
    assert spec.params["work_dir"] == "/tmp/pipeline"
    assert spec.params["env"] == "prod"
    assert spec.params["priority"] == 2
    assert spec.params["color"] == "blue"
    assert spec.params["nested"] == {"start": "2026-01-01", "duration": 604800.0}
    assert spec.params["counts_by_date"] == {"2026-01-15": 7}

    reconstructed = spec.instantiate()
    assert reconstructed == task
    assert isinstance(reconstructed, RichTypedTask)
    assert reconstructed.run_date == date(2026, 1, 15)
    assert reconstructed.started_at == datetime(2026, 1, 15, 10, 30, 45, tzinfo=UTC)
    assert reconstructed.nested == WindowSpec(
        start=date(2026, 1, 1), duration=timedelta(days=7)
    )


def test_task_spec_roundtrip_typed_plain_class() -> None:
    plain = TypedPlainTask(run_date=date(2026, 6, 1), env=SampleEnv.PROD)
    plain_spec = TaskSpec.from_task(plain)
    assert plain_spec.params == {"run_date": "2026-06-01", "env": "prod"}
    plain_back = plain_spec.instantiate()
    assert isinstance(plain_back, TypedPlainTask)
    assert plain_back.run_date == date(2026, 6, 1)
    assert plain_back.env is SampleEnv.PROD


def test_codec_coercions_and_error_handling() -> None:
    assert decode_param("45.5", timedelta, coerce_strings=True) == timedelta(
        seconds=45.5
    )
    with pytest.raises(ValueError, match="Expected timedelta in seconds"):
        decode_param("45.5", timedelta)
    assert decode_param(90, timedelta) == timedelta(seconds=90)
    assert decode_param("PROD", SampleEnv) is SampleEnv.PROD
    assert decode_param("2026-01-15T10:30:00Z", datetime) == datetime(
        2026, 1, 15, 10, 30, 0, tzinfo=UTC
    )
    assert decode_param(None, date | None) is None

    with pytest.raises(ValueError, match="Expected int"):
        decode_param(True, int)
    with pytest.raises(ValueError, match="Expected int"):
        decode_param(3.5, int)
    with pytest.raises(ValueError, match="Expected ISO-8601 date"):
        decode_param(datetime(2026, 1, 15, 12, 0), date)
    with pytest.raises(ValueError, match="Invalid value"):
        decode_param("staging", SampleEnv)
    with pytest.raises(ValueError, match="Expected tuple of length 2"):
        decode_param([1], tuple[int, int])

    with pytest.raises(TypeError, match="is not serializable"):
        encode_param(object())

    with pytest.raises(ValueError, match="Invalid value for parameter 'run_date'"):
        instantiate_task_class(TypedPlainTask, {"run_date": "not-a-date"})


@dataclass(frozen=True)
class InsignificantParamTask(Task):
    date: str
    region: str = "us"
    dry_run_note: str = param(default="default-note", significant=False)
    workers: int = param(default=4, significant=False)


def test_insignificant_params_excluded_from_task_id_and_display_name() -> None:
    t1 = InsignificantParamTask(
        date="2026-01-15", region="us", dry_run_note="run-a", workers=2
    )
    t2 = InsignificantParamTask(
        date="2026-01-15", region="us", dry_run_note="run-b", workers=16
    )
    t3 = InsignificantParamTask(date="2026-01-16", region="us", dry_run_note="run-a")

    s1 = TaskSpec.from_task(t1)
    s2 = TaskSpec.from_task(t2)
    s3 = TaskSpec.from_task(t3)

    assert s1.task_id() == s2.task_id()
    assert s1.task_id() != s3.task_id()
    assert s1.display_name() == "InsignificantParamTask(date='2026-01-15', region='us')"
    assert s1.significant_params() == {"date": "2026-01-15", "region": "us"}
    assert s1.params["dry_run_note"] == "run-a"
    assert s2.params["workers"] == 16
    assert s2.instantiate() == t2


def test_fsspec_target_missing_dependency_raises_helpful_import_error() -> None:
    target = FsspecTarget("memory://bucket/file.json")
    with (
        patch.dict("sys.modules", {"fsspec": None}),
        pytest.raises(ImportError, match="gooigi\\[storage\\]"),
    ):
        target.exists()


def test_local_target_atomic_open_and_bytes(tmp_path: Path) -> None:
    path = tmp_path / "atomic.txt"
    target = LocalTarget(str(path))
    target.write_text("original")

    # Exception inside open("w") must leave original content untouched and clean up temp file
    def _fail_write() -> None:
        with target.open("w") as fh:
            fh.write("partial-corrupt-data")
            raise RuntimeError("abort")

    with pytest.raises(RuntimeError, match="abort"):
        _fail_write()

    assert target.read_text() == "original"
    assert list(tmp_path.iterdir()) == [path]

    # Normal close commits atomically
    with target.open("w") as fh:
        fh.write("updated")
    assert target.read_text() == "updated"

    # Binary read_bytes / write_bytes
    bin_target = LocalTarget(str(tmp_path / "sub" / "blob.bin"))
    assert bin_target.write_bytes(b"\x00\x01\xff") == 3
    assert bin_target.read_bytes() == b"\x00\x01\xff"


@dataclass(frozen=True)
class FinanceTask(Task):
    run_id: uuid.UUID
    amount: Decimal


def test_codec_uuid_and_decimal_roundtrip() -> None:
    uid = uuid.UUID("12345678-1234-5678-1234-567812345678")
    dec = Decimal("12345.6789")
    task = FinanceTask(run_id=uid, amount=dec)
    spec = TaskSpec.from_task(task)
    assert spec.params == {
        "run_id": "12345678-1234-5678-1234-567812345678",
        "amount": "12345.6789",
    }
    restored = spec.instantiate()
    assert restored == task
    assert isinstance(restored, FinanceTask)
    assert restored.run_id == uid
    assert restored.amount == dec

    with pytest.raises(ValueError, match="badly formed hexadecimal UUID"):
        decode_param("not-a-uuid", uuid.UUID)
    with pytest.raises(ValueError, match="Expected Decimal"):
        decode_param("not-a-decimal", Decimal)
    with pytest.raises(ValueError, match="Expected Decimal"):
        decode_param(True, Decimal)


def test_fsspec_target_direct_put_vs_temp_mv_and_bytes(tmp_path: Path) -> None:
    import io
    from unittest.mock import MagicMock

    # 1. Direct single PUT on object-store protocols (s3://) — no temp object or mv
    s3_store: dict[str, bytes] = {}

    class FakeObjectFS:
        protocol = ("s3", "s3a")
        mv_called = False

        def open(self, path: str, mode: str = "rb", **kwargs: object) -> object:
            if "w" in mode:

                class _Buf(io.BytesIO):
                    def close(self) -> None:
                        s3_store[path] = self.getvalue()
                        super().close()

                return _Buf()
            if "b" not in mode:
                return io.StringIO(s3_store[path].decode("utf-8"))
            return io.BytesIO(s3_store[path])

        def exists(self, path: str) -> bool:
            return path in s3_store

        def mv(self, src: str, dst: str) -> None:
            self.mv_called = True
            s3_store[dst] = s3_store.pop(src)

        def rm(self, path: str) -> None:
            s3_store.pop(path, None)

        def makedirs(self, path: str, exist_ok: bool = True) -> None:
            pass

    fake_s3 = FakeObjectFS()
    fake_fsspec = MagicMock()
    fake_fsspec.core.url_to_fs.return_value = (fake_s3, "bucket/data.bin")

    with patch.dict("sys.modules", {"fsspec": fake_fsspec}):
        t = FsspecTarget("s3://bucket/data.bin")
        t.write_bytes(b"hello-s3")
        assert fake_s3.mv_called is False
        assert t.read_bytes() == b"hello-s3"
        t.write_text("hello-text")
        assert t.read_text() == "hello-text"
        assert fake_s3.mv_called is False

    # 2. Rename-capable backend (e.g. file://) uses temp + mv and cleans up without double-write on failure
    local_store: dict[str, bytes] = {}
    rm_paths: list[str] = []

    class FakePosixFS:
        protocol = "file"
        fail_mv = False

        def open(self, path: str, mode: str = "rb", **kwargs: object) -> object:
            if "w" in mode:

                class _Buf(io.BytesIO):
                    def close(self) -> None:
                        local_store[path] = self.getvalue()
                        super().close()

                return _Buf()
            return io.BytesIO(local_store[path])

        def exists(self, path: str) -> bool:
            return path in local_store

        def mv(self, src: str, dst: str) -> None:
            if self.fail_mv:
                raise OSError("rename failed")
            local_store[dst] = local_store.pop(src)

        def rm(self, path: str) -> None:
            rm_paths.append(path)
            local_store.pop(path, None)

        def makedirs(self, path: str, exist_ok: bool = True) -> None:
            pass

    fake_posix = FakePosixFS()
    fake_fsspec2 = MagicMock()
    fake_fsspec2.core.url_to_fs.return_value = (fake_posix, "/data/out.txt")

    with patch.dict("sys.modules", {"fsspec": fake_fsspec2}):
        t2 = FsspecTarget("file:///data/out.txt")
        t2.write_text("ok")
        assert local_store == {"/data/out.txt": b"ok"}

        fake_posix.fail_mv = True
        with pytest.raises(OSError, match="rename failed"):
            t2.write_text("should-not-overwrite")
        assert local_store == {"/data/out.txt": b"ok"}
        assert len(rm_paths) == 1


@dataclass(frozen=True)
class FloatIdentityTask(Task):
    ratio: float


def test_task_id_normalizes_int_for_float_fields_and_fsspec_hashable() -> None:
    a = TaskSpec.from_task(FloatIdentityTask(ratio=1))
    b = TaskSpec.from_task(FloatIdentityTask(ratio=1.0))
    assert a.params == {"ratio": 1.0}
    assert a.task_id() == b.task_id()

    t1 = FsspecTarget("s3://bucket/key", storage_options={"anon": True})
    t2 = FsspecTarget("s3://bucket/key", storage_options={"anon": True})
    assert t1 == t2
    assert hash(t1) == hash(t2)
    assert len({t1, t2}) == 1
    with pytest.raises(TypeError):
        t1.storage_options["anon"] = False  # type: ignore[index]


def test_codec_and_task_id_reject_non_finite_floats() -> None:
    for bad in (float("nan"), float("inf"), float("-inf")):
        with pytest.raises(ValueError, match="Non-finite float"):
            encode_param(bad)
        with pytest.raises(ValueError, match="Non-finite float"):
            TaskSpec.from_task(FloatIdentityTask(ratio=bad))
        raw_spec = TaskSpec(
            module=FloatIdentityTask.__module__,
            class_name=FloatIdentityTask.__name__,
            params={"ratio": bad},
        )
        with pytest.raises(ValueError, match="Out of range float values"):
            raw_spec.task_id()


def test_task_config_is_immutable_and_json_serializable() -> None:
    import json

    raw_resources = {"gpu": 1}
    raw_errors = ["ValueError"]
    cfg = TaskConfig(
        task_queue="default",
        resources=raw_resources,
        non_retryable_error_types=raw_errors,
    )
    # Mutating caller inputs must not affect the frozen TaskConfig.
    raw_resources["gpu"] = 99
    raw_errors.append("KeyError")
    assert cfg.resources == {"gpu": 1}
    assert cfg.non_retryable_error_types == ("ValueError",)
    assert cfg.task_queue == "default"
    assert cfg.task_queue != TaskConfig().task_queue

    # Mutating cfg.resources directly must raise TypeError.
    with pytest.raises(TypeError, match="immutable"):
        cfg.resources["gpu"] = 2  # type: ignore[index]
    with pytest.raises(TypeError, match="immutable"):
        cfg.resources.clear()  # type: ignore[attr-defined]

    # Must still serialize cleanly with stdlib json.dumps (Temporal payload converter).
    assert json.loads(json.dumps(cfg.resources)) == {"gpu": 1}


@dataclass(frozen=True)
class UnionAndSetTask(Task):
    account_id: int | str
    flag_or_label: bool | str
    tags: frozenset[str]
    optional_ratio: float | None = None
    ratios: tuple[float, ...] = ()


def test_codec_preserves_union_strings_frozenset_and_nested_floats() -> None:
    t1 = UnionAndSetTask(
        account_id="00123",
        flag_or_label="true",
        tags=frozenset({"beta", "alpha"}),
        optional_ratio=1,
        ratios=(1, 2.5),
    )
    t2 = UnionAndSetTask(
        account_id="00123",
        flag_or_label="true",
        tags=frozenset({"alpha", "beta"}),
        optional_ratio=1.0,
        ratios=(1.0, 2.5),
    )
    s1 = TaskSpec.from_task(t1)
    s2 = TaskSpec.from_task(t2)

    assert s1.task_id() == s2.task_id()
    assert s1.params["tags"] == ["alpha", "beta"]
    assert s1.params["optional_ratio"] == 1.0
    assert s1.params["ratios"] == [1.0, 2.5]

    restored = s1.instantiate()
    assert isinstance(restored, UnionAndSetTask)
    assert restored.account_id == "00123"
    assert isinstance(restored.account_id, str)
    assert restored.flag_or_label == "true"
    assert isinstance(restored.flag_or_label, str)
    assert restored.tags == frozenset({"alpha", "beta"})

    # Integer and boolean values on the same unions still decode as int / bool.
    t_num = UnionAndSetTask(
        account_id=123,
        flag_or_label=True,
        tags=frozenset(),
    )
    restored_num = TaskSpec.from_task(t_num).instantiate()
    assert isinstance(restored_num, UnionAndSetTask)
    assert restored_num.account_id == 123
    assert type(restored_num.account_id) is int
    assert restored_num.flag_or_label is True


def test_task_config_and_task_with_config_field_are_hashable() -> None:
    @dataclass(frozen=True)
    class HashableConfigTask(Task):
        work_dir: str
        config: TaskConfig = field(default_factory=lambda: TaskConfig(task_queue="gpu"))

    cfg = TaskConfig(
        task_queue="gpu",
        resources={"gpu": 1, "db": 2},
        non_retryable_error_types=["ValueError", "KeyError"],
    )
    assert isinstance(hash(cfg), int)
    t1 = HashableConfigTask(work_dir="/tmp/a", config=cfg)
    t2 = HashableConfigTask(work_dir="/tmp/a", config=cfg)
    assert hash(t1) == hash(t2)
    assert len({t1, t2}) == 1


def test_fsspec_target_open_write_is_atomic_and_aborts_on_error() -> None:
    pytest.importorskip("fsspec")
    uid = uuid.uuid4().hex[:8]
    target = FsspecTarget(f"memory://gooigi-atomic-{uid}/nested/output.txt")

    def _write_then_fail() -> None:
        with target.open("w") as fh:
            fh.write("partial-data")
            raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        _write_then_fail()
    assert not target.exists()

    with target.open("w") as fh:
        fh.write("complete-data")
    assert target.exists()
    assert target.read_text() == "complete-data"

    with pytest.raises(FileExistsError):
        target.open("x")


def test_fsspec_write_bytes_discards_on_object_store_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    discarded = False
    closed = False

    class _FakeS3Handle:
        def write(self, _data: bytes) -> int:
            raise OSError("network dropped mid-upload")

        def discard(self) -> None:
            nonlocal discarded
            discarded = True

        def close(self) -> None:
            nonlocal closed
            closed = True

    class _FakeS3FS:
        protocol = "s3"

        def open(self, _path: str, mode: str = "rb", **_kwargs: Any) -> _FakeS3Handle:
            return _FakeS3Handle()

    target = FsspecTarget("s3://my-bucket/path/file.bin")
    monkeypatch.setattr(
        FsspecTarget,
        "_fs_and_path",
        lambda _self: (_FakeS3FS(), "my-bucket/path/file.bin"),
    )

    with pytest.raises(OSError, match="network dropped"):
        target.write_bytes(b"hello")

    assert discarded is True
    assert closed is False


def test_fsspec_target_exclusive_create_local_backend(tmp_path: Path) -> None:
    dest = tmp_path / "exclusive.txt"
    target = FsspecTarget(f"file://{dest}")
    with target.open("x", encoding="utf-8") as fh:
        fh.write("first")
    assert dest.read_text(encoding="utf-8") == "first"

    with pytest.raises(FileExistsError):
        target.open("x", encoding="utf-8")


@dataclass(frozen=True)
class LiteralParamTask(Task):
    env: Literal["dev", "staging", "prod"] = "dev"
    tier: Literal[1, 2, 3] = 1


def test_literal_codec_cli_and_ui_introspection() -> None:
    assert decode_param("prod", Literal["dev", "prod"]) == "prod"
    assert decode_param(2, Literal[1, 2]) == 2
    assert decode_param("2", Literal[1, 2], coerce_strings=True) == 2
    with pytest.raises(ValueError, match="Expected one of"):
        decode_param(True, Literal[1, 2])
    with pytest.raises(ValueError, match="Expected one of"):
        decode_param("qa", Literal["dev", "prod"])

    inst = instantiate_task_from_cli_params(
        LiteralParamTask, {"env": "staging", "tier": "3"}
    )
    assert isinstance(inst, LiteralParamTask)
    assert inst.env == "staging"
    assert inst.tier == 3

    info = inspect_task_spec(
        f"{LiteralParamTask.__module__}:{LiteralParamTask.__name__}"
    )
    by_name = {f["name"]: f for f in info["fields"]}
    assert by_name["env"]["input_type"] == "enum"
    assert by_name["env"]["choices"] == ["dev", "staging", "prod"]
    assert by_name["tier"]["input_type"] == "enum"
    assert by_name["tier"]["choices"] == [1, 2, 3]


def test_apply_task_config_override_all_fields_and_unknown_rejection() -> None:
    cfg = apply_task_config_override(
        {
            "task_queue": "gpu",
            "resources": {"gpu": 2},
            "max_attempts": 4,
            "timeout_seconds": 900,
            "heartbeat_timeout_seconds": 45,
            "retry_initial_interval_seconds": 2.5,
            "retry_backoff_coefficient": 1.5,
            "non_retryable_error_types": ["ValueError", "KeyError"],
            "auto_heartbeat": False,
            "verify_complete": False,
        }
    )
    assert cfg.task_queue == "gpu"
    assert dict(cfg.resources) == {"gpu": 2}
    assert cfg.max_attempts == 4
    assert cfg.timeout_seconds == 900
    assert cfg.heartbeat_timeout_seconds == 45
    assert cfg.retry_initial_interval_seconds == 2.5
    assert cfg.retry_backoff_coefficient == 1.5
    assert tuple(cfg.non_retryable_error_types) == ("ValueError", "KeyError")
    assert cfg.auto_heartbeat is False
    assert cfg.verify_complete is False

    with pytest.raises(ValueError, match="Unknown TaskConfig override field"):
        apply_task_config_override({"max_attempt": 3})


def test_encode_param_normalizes_aware_datetime_to_utc_and_stable_task_id() -> None:
    from datetime import timezone

    @dataclass(frozen=True)
    class TsTask(Task):
        ts: datetime

    utc_dt = datetime(2026, 1, 15, 10, 30, 0, tzinfo=UTC)
    ist_tz = timezone(timedelta(hours=5, minutes=30))
    ist_dt = utc_dt.astimezone(ist_tz)
    naive_dt = datetime(2026, 1, 15, 10, 30, 0)

    assert encode_param(utc_dt) == "2026-01-15T10:30:00+00:00"
    assert encode_param(ist_dt) == "2026-01-15T10:30:00+00:00"
    assert encode_param(naive_dt) == "2026-01-15T10:30:00"

    s_utc = TaskSpec.from_task(TsTask(ts=utc_dt))
    s_ist = TaskSpec.from_task(TsTask(ts=ist_dt))
    assert s_utc.task_id() == s_ist.task_id()


def test_task_spec_task_id_defaults_to_16_hex_chars_and_validates_length() -> None:
    spec = TaskSpec(module="pkg.mod", class_name="MyTask", params={"a": 1})
    tid_16 = spec.task_id()
    prefix, digest_16 = tid_16.rsplit(":", 1)
    assert prefix == "pkg.mod.MyTask"
    assert len(digest_16) == 16

    tid_12 = spec.task_id(digest_length=12)
    _, digest_12 = tid_12.rsplit(":", 1)
    assert len(digest_12) == 12
    assert digest_16.startswith(digest_12)

    with pytest.raises(ValueError, match="digest_length must be between 1 and 64"):
        spec.task_id(digest_length=0)
    with pytest.raises(ValueError, match="digest_length must be between 1 and 64"):
        spec.task_id(digest_length=65)
