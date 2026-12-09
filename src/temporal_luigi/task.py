"""User-facing Luigi task and target abstractions.

This module intentionally has ZERO imports from ``temporalio``. Pipeline authors
write ordinary Python dataclasses without worrying about Temporal determinism,
serialization, or replay semantics.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Callable, Generator, Iterator, Mapping, Sequence
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import dataclass, field
import json
import os
from pathlib import Path
import tempfile
from typing import IO, Any

ProgressUpdateCallback = Callable[[str | None, float | None, Any], None]
ProgressReaderCallback = Callable[[], dict[str, Any] | None]

_UNSET = object()

_PROGRESS_UPDATE: ContextVar[ProgressUpdateCallback | None] = ContextVar(
    "_temporal_luigi_progress_update", default=None
)
_PROGRESS_READER: ContextVar[ProgressReaderCallback | None] = ContextVar(
    "_temporal_luigi_progress_reader", default=None
)


@contextmanager
def bind_progress_context(
    on_update: ProgressUpdateCallback,
    on_read: ProgressReaderCallback,
) -> Iterator[None]:
    """Bind callbacks for progress reporting and checkpoint resumption."""
    tok_update = _PROGRESS_UPDATE.set(on_update)
    tok_read = _PROGRESS_READER.set(on_read)
    try:
        yield
    finally:
        _PROGRESS_UPDATE.reset(tok_update)
        _PROGRESS_READER.reset(tok_read)


class Target(ABC):
    """Represents a materialized output produced by a :class:`LuigiTask`."""

    @abstractmethod
    def exists(self) -> bool:
        """Return ``True`` if the target already exists and the task can be skipped."""

    def version_matches(self, expected_version: str) -> bool:
        """Return ``True`` if this target exists and matches ``expected_version``."""
        return self.exists()

    def record_version(self, version: str) -> None:  # noqa: B027
        """Persist ``version`` metadata for this target (optional no-op by default)."""


@dataclass(frozen=True)
class LocalTarget(Target):
    """A filesystem-backed :class:`Target` with atomic write helpers and version metadata.

    ``write_text()``, ``write_json()``, and ``temporary_path()`` write to a
    temporary sibling file and atomically ``os.replace()`` on completion so
    crashed tasks never leave partial files that pass ``exists()``. For
    distributed workers without a shared filesystem, subclass :class:`Target`
    for object storage (S3/GCS) or databases.
    """

    path: str

    def exists(self) -> bool:
        return Path(self.path).exists()

    def meta_path(self) -> Path:
        """Return the hidden sibling path used to store cascading version metadata."""
        dest = Path(self.path)
        return dest.with_name(f".{dest.name}.luigi-meta.json")

    def version_matches(self, expected_version: str) -> bool:
        if not self.exists():
            return False
        meta_file = self.meta_path()
        if not meta_file.exists():
            return False
        try:
            meta = json.loads(meta_file.read_text(encoding="utf-8"))
        except (OSError, json.JSONDecodeError):
            return False
        return (
            isinstance(meta, dict) and meta.get("effective_version") == expected_version
        )

    def record_version(self, version: str) -> None:
        meta_target = LocalTarget(str(self.meta_path()))
        meta_target.write_json({"effective_version": version})

    @contextmanager
    def temporary_path(self) -> Iterator[Path]:
        """Yield a temporary sibling path and atomically replace ``self.path`` on exit."""
        dest = Path(self.path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent)
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        try:
            yield tmp_path
            os.replace(tmp_path, dest)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def open(self, mode: str = "r", **kwargs: Any) -> IO[Any]:
        """Open the target file, creating parent directories on write modes."""
        target_path = Path(self.path)
        if any(flag in mode for flag in ("w", "a", "x", "+")):
            target_path.parent.mkdir(parents=True, exist_ok=True)
        return target_path.open(mode, **kwargs)

    def read_text(self, encoding: str = "utf-8") -> str:
        return Path(self.path).read_text(encoding=encoding)

    def write_text(self, content: str, encoding: str = "utf-8") -> int:
        """Atomically write text to ``self.path`` via a temporary sibling file."""
        with self.temporary_path() as tmp:
            return tmp.write_text(content, encoding=encoding)

    def read_json(self, encoding: str = "utf-8") -> Any:
        """Read and JSON-decode the contents of ``self.path``."""
        return json.loads(self.read_text(encoding=encoding))

    def write_json(self, data: Any, encoding: str = "utf-8") -> int:
        """Atomically JSON-encode and write ``data`` to ``self.path``."""
        return self.write_text(json.dumps(data), encoding=encoding)


TaskOutput = Target | Sequence[Target] | Mapping[str, Target] | None
TaskDependency = "LuigiTask | Sequence[LuigiTask] | Mapping[str, LuigiTask]"


def resolve_task_outputs(value: Any) -> Any:
    """Mirror a ``LuigiTask`` (or list/dict of tasks) with their ``output()`` values."""
    if value is None:
        return None
    if isinstance(value, LuigiTask):
        return value.output()
    if isinstance(value, list):
        return [t.output() for t in value]
    if isinstance(value, tuple):
        return tuple(t.output() for t in value)
    if isinstance(value, Mapping):
        return {k: t.output() for k, t in value.items()}
    raise TypeError(
        "Expected LuigiTask, Sequence[LuigiTask], or Mapping[str, LuigiTask], "
        f"got {type(value).__name__}"
    )


def _iter_targets(target: Any) -> Iterator[Target]:
    if target is None:
        return
    if isinstance(target, Target):
        yield target
        return
    if isinstance(target, (list, tuple)):
        for item in target:
            yield from _iter_targets(item)
        return
    if isinstance(target, Mapping):
        for item in target.values():
            yield from _iter_targets(item)
        return
    raise TypeError(
        "Expected Target, Sequence[Target], Mapping[str, Target], or None; "
        f"got {type(target).__name__}"
    )


def _targets_complete(target: Any, expected_version: str | None = None) -> bool:
    if target is None:
        return False
    targets = list(_iter_targets(target))
    if not targets:
        return False
    if expected_version is None:
        return all(t.exists() for t in targets)
    return all(t.version_matches(expected_version) for t in targets)


@dataclass(frozen=True)
class TaskConfig:
    """Scheduling, retry, timeout, and versioning policy for a :class:`LuigiTask`."""

    task_queue: str = "default"
    resources: dict[str, int] = field(default_factory=dict)
    version: str | None = None
    max_attempts: int | None = None
    timeout_seconds: int | None = None
    heartbeat_timeout_seconds: int | None = None
    retry_initial_interval_seconds: float = 1.0
    retry_backoff_coefficient: float = 2.0


class LuigiTask:
    """Base class for user-defined Luigi tasks.

    Subclasses should be decorated with ``@dataclass(frozen=True)`` and declare
    typed task parameters as dataclass fields (primitives, ``date``, ``datetime``,
    ``time``, ``timedelta``, ``Path``, ``Enum``, ``UUID``, ``Decimal``, ``Literal``,
    typed collections, nested dataclasses, or duck-typed Pydantic v2 models).
    Override ``config`` with a :class:`TaskConfig` instance to customize
    ``task_queue``, ``resources``, ``version``, retries, or timeouts without
    polluting task parameter names.
    """

    config: TaskConfig = TaskConfig()

    def requires(self) -> LuigiTask | Sequence[LuigiTask] | Mapping[str, LuigiTask]:
        """Return upstream task(s) that must complete before this task runs."""
        return []

    def output(self) -> TaskOutput:
        """Return the :class:`Target` (or sequence/mapping of Targets) produced."""
        return None

    def input(self) -> Any:
        """Return the ``output()``(s) of ``self.requires()``, preserving structure."""
        return resolve_task_outputs(self.requires())

    def complete(self) -> bool:
        """Return ``True`` if all declared outputs already exist."""
        return _targets_complete(self.output())

    def complete_for_version(self, expected_version: str | None) -> bool:
        """Return ``True`` if outputs exist and match ``expected_version``."""
        if expected_version is None:
            return self.complete()
        return _targets_complete(self.output(), expected_version=expected_version)

    def record_output_version(self, version: str) -> None:
        """Stamp ``version`` metadata onto all declared output targets."""
        for target in _iter_targets(self.output()):
            target.record_version(version)

    def set_status_message(self, message: str) -> None:
        """Report a live status message (surfaced via Temporal Activity Heartbeats)."""
        cb = _PROGRESS_UPDATE.get()
        if cb is not None:
            cb(message, None, _UNSET)

    def set_progress_percentage(self, percentage: float) -> None:
        """Report live progress 0.0-100.0 (surfaced via Temporal Activity Heartbeats)."""
        cb = _PROGRESS_UPDATE.get()
        if cb is not None:
            cb(None, float(percentage), _UNSET)

    def set_checkpoint(self, checkpoint: Any) -> None:
        """Persist JSON-serializable checkpoint data into Temporal Heartbeat details."""
        cb = _PROGRESS_UPDATE.get()
        if cb is not None:
            cb(None, None, checkpoint)

    def get_last_progress(self) -> dict[str, Any] | None:
        """Return the latest reported progress/checkpoint dict (including from prior retries)."""
        reader = _PROGRESS_READER.get()
        if reader is None:
            return None
        return reader()

    def get_last_checkpoint(self, default: Any = None) -> Any:
        """Return the last persisted checkpoint from a previous attempt, or ``default``."""
        progress = self.get_last_progress()
        if progress is None or "checkpoint" not in progress:
            return default
        return progress["checkpoint"]

    def run(
        self,
    ) -> (
        Generator[LuigiTask | Sequence[LuigiTask] | Mapping[str, LuigiTask], Any, None]
        | None
    ):
        """Execute the task, optionally yielding dynamic upstream dependencies.

        Yielded dependencies send back their ``output()`` targets matching the
        structure yielded (e.g. ``a_out, b_out = yield [TaskA(...), TaskB(...)]``).
        """
        return None
