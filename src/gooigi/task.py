"""User-facing Gooigi task and target abstractions.

This module intentionally has ZERO imports from ``temporalio``. Pipeline authors
write ordinary Python dataclasses without worrying about Temporal determinism,
serialization, or replay semantics.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import (
    AsyncGenerator,
    Awaitable,
    Callable,
    Coroutine,
    Generator,
    Iterator,
    Mapping,
    Sequence,
)
from contextlib import contextmanager
from contextvars import ContextVar
from dataclasses import MISSING, dataclass, field
import inspect
import json
import os
from pathlib import Path
import tempfile
from types import MappingProxyType
from typing import IO, Any
import uuid

ProgressUpdateCallback = Callable[[str | None, float | None, Any], None]
ProgressReaderCallback = Callable[[], dict[str, Any] | None]

_UNSET = object()

_PROGRESS_UPDATE: ContextVar[ProgressUpdateCallback | None] = ContextVar(
    "_gooigi_progress_update", default=None
)
_PROGRESS_READER: ContextVar[ProgressReaderCallback | None] = ContextVar(
    "_gooigi_progress_reader", default=None
)


def param(
    *,
    default: Any = MISSING,
    default_factory: Any = MISSING,
    significant: bool = True,
    repr: bool = True,
    compare: bool = True,
    metadata: Mapping[str, Any] | None = None,
) -> Any:
    """Declare a dataclass field with Gooigi parameter metadata.

    Set ``significant=False`` for runtime tuning or environment fields (such as
    ``batch_size``, ``threads``, or ``dry_run``) that should be passed to the
    task on workers without affecting its canonical :meth:`TaskSpec.task_id`.
    """
    merged_meta: dict[str, Any] = dict(metadata or {})
    merged_meta["significant"] = significant
    if default is not MISSING and default_factory is not MISSING:
        raise ValueError("Cannot specify both 'default' and 'default_factory'")
    if default_factory is not MISSING:
        return field(
            default_factory=default_factory,
            repr=repr,
            compare=compare,
            metadata=merged_meta,
        )
    if default is not MISSING:
        return field(
            default=default,
            repr=repr,
            compare=compare,
            metadata=merged_meta,
        )
    return field(repr=repr, compare=compare, metadata=merged_meta)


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
    """Represents a materialized output produced by a :class:`Task`."""

    @abstractmethod
    def exists(self) -> bool | Awaitable[bool]:
        """Return ``True`` if the target already exists and the task can be skipped.

        Subclasses may implement this as either a regular ``def`` or an
        ``async def`` method.
        """

    def version_matches(self, expected_version: str) -> bool | Awaitable[bool]:
        """Return ``True`` if this target exists and matches ``expected_version``.

        Fails closed (returns ``False``) by default when a ``Target`` subclass
        does not implement version metadata tracking so versioned tasks never
        silently ignore ``expected_version``.

        Subclasses may implement this as either a regular ``def`` or an
        ``async def`` method.
        """
        return False

    def record_version(self, version: str) -> Awaitable[None] | None:  # noqa: B027
        """Persist ``version`` metadata for this target (optional no-op by default).

        Subclasses may implement this as either a regular ``def`` or an
        ``async def`` method.
        """


class _AtomicLocalFile:
    """File-like proxy that stages writes in a sibling temp file and atomically replaces on close."""

    def __init__(
        self,
        dest: Path,
        tmp_path: Path,
        fh: IO[Any],
        *,
        exclusive: bool = False,
    ) -> None:
        self._dest = dest
        self._tmp_path = tmp_path
        self._fh = fh
        self._exclusive = exclusive
        self._closed = False
        self._aborted = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fh, name)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._fh)

    def __next__(self) -> Any:
        return next(self._fh)

    def __enter__(self) -> _AtomicLocalFile:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type is not None:
            self._aborted = True
        self.close()

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if not self._aborted:
                self._fh.flush()
            self._fh.close()
            if self._aborted:
                self._tmp_path.unlink(missing_ok=True)
            elif self._exclusive:
                try:
                    os.link(self._tmp_path, self._dest)
                finally:
                    self._tmp_path.unlink(missing_ok=True)
            else:
                os.replace(self._tmp_path, self._dest)
        except BaseException:
            self._tmp_path.unlink(missing_ok=True)
            raise


_ATOMIC_PUT_PROTOCOLS = frozenset({"s3", "s3a", "gs", "gcs", "az", "abfs", "abfss"})


@dataclass(frozen=True)
class LocalTarget(Target):
    """A filesystem-backed :class:`Target` with atomic write helpers and version metadata.

    ``open("w")`` (and ``"wb"``, ``"x"``, ``"xb"``), ``write_text()``,
    ``write_bytes()``, ``write_json()``, and ``temporary_path()`` write to a
    temporary sibling file and atomically ``os.replace()`` on close/completion
    so crashed tasks never leave partial files that pass ``exists()``. For
    distributed workers without a shared filesystem, use :class:`FsspecTarget`
    or subclass :class:`Target` for object storage (S3/GCS) or databases.
    """

    path: str

    def exists(self) -> bool:
        return Path(self.path).exists()

    def meta_path(self) -> Path:
        """Return the hidden sibling path used to store cascading version metadata."""
        dest = Path(self.path)
        return dest.with_name(f".{dest.name}.gooigi-meta.json")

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

    def open(self, mode: str = "r", **kwargs: Any) -> Any:
        """Open the target file, creating parent directories on write modes.

        Write (``"w"``/``"wb"``) and exclusive-create (``"x"``/``"xb"``) modes
        stage writes in a temporary sibling file and atomically replace
        ``self.path`` on clean close (matching classic Luigi). If an exception
        exits a ``with`` block, the temporary file is removed and ``self.path``
        is left untouched. Append (``"a"``) and read/write (``"r+"``) modes open
        ``self.path`` directly.
        """
        target_path = Path(self.path)
        if any(flag in mode for flag in ("w", "x")) and "a" not in mode:
            exclusive = "x" in mode
            if exclusive and target_path.exists():
                raise FileExistsError(f"File exists: {target_path}")
            target_path.parent.mkdir(parents=True, exist_ok=True)
            fd, tmp_name = tempfile.mkstemp(
                prefix=f".{target_path.name}.",
                suffix=".tmp",
                dir=str(target_path.parent),
            )
            tmp_path = Path(tmp_name)
            tmp_mode = mode.replace("x", "w")
            try:
                fh = os.fdopen(fd, tmp_mode, **kwargs)
            except BaseException:
                os.close(fd)
                tmp_path.unlink(missing_ok=True)
                raise
            return _AtomicLocalFile(target_path, tmp_path, fh, exclusive=exclusive)

        if any(flag in mode for flag in ("a", "+")):
            target_path.parent.mkdir(parents=True, exist_ok=True)
        return target_path.open(mode, **kwargs)

    def read_bytes(self) -> bytes:
        return Path(self.path).read_bytes()

    def write_bytes(self, content: bytes) -> int:
        """Atomically write raw bytes to ``self.path`` via a temporary sibling file."""
        with self.temporary_path() as tmp:
            return tmp.write_bytes(content)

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


@dataclass(frozen=True)
class FsspecTarget(Target):
    """Cloud and remote filesystem :class:`Target` powered by ``fsspec``.

    Supports any URI protocol handled by installed ``fsspec`` backends (such as
    ``s3://``, ``gs://``, ``az://``, ``abfs://``, ``sftp://``, or ``memory://``).
    Install with ``pip install 'gooigi[storage]'`` plus the backend package
    (e.g. ``s3fs`` or ``gcsfs``).
    """

    path: str
    storage_options: Mapping[str, Any] = field(default_factory=dict)

    def __post_init__(self) -> None:
        object.__setattr__(
            self, "storage_options", MappingProxyType(dict(self.storage_options))
        )

    def __hash__(self) -> int:
        opts_key = json.dumps(
            dict(self.storage_options),
            sort_keys=True,
            separators=(",", ":"),
            default=str,
        )
        return hash((self.path, opts_key))

    def _fs_and_path(self) -> tuple[Any, str]:
        try:
            import fsspec  # type: ignore[import-not-found]
        except ImportError as err:
            raise ImportError(
                "FsspecTarget requires 'fsspec'. Install with: pip install 'gooigi[storage]'"
            ) from err
        fs, fs_path = fsspec.core.url_to_fs(self.path, **self.storage_options)
        return fs, str(fs_path)

    def _protocol_name(self, fs: Any) -> str:
        if "://" in self.path:
            return self.path.split("://", 1)[0].lower()
        proto = getattr(fs, "protocol", "")
        if isinstance(proto, str):
            return proto.lower()
        if isinstance(proto, (tuple, list)) and proto:
            return str(proto[0]).lower()
        return ""

    def exists(self) -> bool:
        fs, fs_path = self._fs_and_path()
        return bool(fs.exists(fs_path))

    def meta_path(self) -> str:
        """Return the sibling metadata URI used for cascading target versioning."""
        if "/" in self.path:
            parent, name = self.path.rsplit("/", 1)
            return f"{parent}/.{name}.gooigi-meta.json"
        return f".{self.path}.gooigi-meta.json"

    def version_matches(self, expected_version: str) -> bool:
        if not self.exists():
            return False
        meta_target = FsspecTarget(
            self.meta_path(), storage_options=dict(self.storage_options)
        )
        if not meta_target.exists():
            return False
        try:
            meta = meta_target.read_json()
        except (OSError, json.JSONDecodeError):
            return False
        return (
            isinstance(meta, dict) and meta.get("effective_version") == expected_version
        )

    def record_version(self, version: str) -> None:
        meta_target = FsspecTarget(
            self.meta_path(), storage_options=dict(self.storage_options)
        )
        meta_target.write_json({"effective_version": version})

    def open(self, mode: str = "r", **kwargs: Any) -> Any:
        """Open the remote file via ``fsspec``."""
        fs, fs_path = self._fs_and_path()
        if (
            any(flag in mode for flag in ("w", "a", "x", "+"))
            and self._protocol_name(fs) not in _ATOMIC_PUT_PROTOCOLS
            and "/" in fs_path
        ):
            parent = fs_path.rsplit("/", 1)[0]
            if parent:
                fs.makedirs(parent, exist_ok=True)
        return fs.open(fs_path, mode=mode, **kwargs)

    def read_bytes(self) -> bytes:
        with self.open("rb") as fh:
            return bytes(fh.read())

    def write_bytes(self, content: bytes) -> int:
        """Write raw bytes atomically.

        On object stores where single-PUT writes are already atomic
        (``s3``, ``gs``, ``gcs``, ``az``, ``abfs``), writes directly to the
        destination key. On rename-capable filesystems, stages through a
        temporary sibling file and moves it into place.
        """
        fs, fs_path = self._fs_and_path()
        if self._protocol_name(fs) in _ATOMIC_PUT_PROTOCOLS:
            with fs.open(fs_path, "wb") as fh:
                fh.write(content)
            return len(content)

        if "/" in fs_path:
            parent, name = fs_path.rsplit("/", 1)
            if parent:
                fs.makedirs(parent, exist_ok=True)
            tmp_path = f"{parent}/.{name}.{uuid.uuid4().hex[:8]}.tmp"
        else:
            tmp_path = f".{fs_path}.{uuid.uuid4().hex[:8]}.tmp"

        try:
            with fs.open(tmp_path, "wb") as fh:
                fh.write(content)
            fs.mv(tmp_path, fs_path)
            return len(content)
        except BaseException:
            try:
                if fs.exists(tmp_path):
                    fs.rm(tmp_path)
            except Exception:
                pass
            raise

    def read_text(self, encoding: str = "utf-8") -> str:
        with self.open("r", encoding=encoding) as fh:
            return str(fh.read())

    def write_text(self, content: str, encoding: str = "utf-8") -> int:
        """Write text atomically (single PUT on object stores, temp+rename elsewhere)."""
        self.write_bytes(content.encode(encoding))
        return len(content)

    def read_json(self, encoding: str = "utf-8") -> Any:
        return json.loads(self.read_text(encoding=encoding))

    def write_json(self, data: Any, encoding: str = "utf-8") -> int:
        return self.write_text(json.dumps(data), encoding=encoding)


TaskOutput = Target | Sequence[Target] | Mapping[str, Target] | None
TaskDependency = "Task | Sequence[Task] | Mapping[str, Task]"


def resolve_task_outputs(value: Any) -> Any:
    """Mirror a ``Task`` (or list/dict of tasks) with their ``output()`` values."""
    if value is None:
        return None
    if isinstance(value, Task):
        return value.output()
    if isinstance(value, list):
        return [t.output() for t in value]
    if isinstance(value, tuple):
        return tuple(t.output() for t in value)
    if isinstance(value, Mapping):
        return {k: t.output() for k, t in value.items()}
    raise TypeError(
        "Expected Task, Sequence[Task], or Mapping[str, Task], "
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


def _iter_tasks(value: Any) -> Iterator[Task]:
    if value is None:
        return
    if isinstance(value, Task):
        yield value
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            yield from _iter_tasks(item)
        return
    if isinstance(value, Mapping):
        for item in value.values():
            yield from _iter_tasks(item)
        return
    raise TypeError(
        "Expected Task, Sequence[Task], Mapping[str, Task], or None; "
        f"got {type(value).__name__}"
    )


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _targets_complete(target: Any, expected_version: str | None = None) -> bool:
    if target is None:
        return False
    targets = list(_iter_targets(target))
    if not targets:
        return False
    for t in targets:
        res = (
            t.exists()
            if expected_version is None
            else t.version_matches(expected_version)
        )
        if inspect.isawaitable(res):
            if inspect.iscoroutine(res):
                res.close()
            raise TypeError(
                f"{type(t).__name__} has an async completion check; "
                "await it via Gooigi's async execution path"
            )
        if not res:
            return False
    return True


async def _targets_complete_async(
    target: Any, expected_version: str | None = None
) -> bool:
    if target is None:
        return False
    targets = list(_iter_targets(target))
    if not targets:
        return False
    for t in targets:
        res = (
            t.exists()
            if expected_version is None
            else t.version_matches(expected_version)
        )
        if not bool(await _maybe_await(res)):
            return False
    return True


def _targets_have_async_check(target: Any, expected_version: str | None = None) -> bool:
    for t in _iter_targets(target):
        if inspect.iscoroutinefunction(t.exists):
            return True
        if expected_version is not None and inspect.iscoroutinefunction(
            t.version_matches
        ):
            return True
    return False


@dataclass(frozen=True)
class TaskConfig:
    """Scheduling, retry, timeout, and versioning policy for a :class:`Task`."""

    task_queue: str = "default"
    resources: dict[str, int] = field(default_factory=dict)
    version: str | None = None
    max_attempts: int | None = None
    timeout_seconds: int | None = None
    heartbeat_timeout_seconds: int | None = None
    retry_initial_interval_seconds: float = 1.0
    retry_backoff_coefficient: float = 2.0
    non_retryable_error_types: list[str] = field(default_factory=list)
    auto_heartbeat: bool = True
    verify_complete: bool = True


class Task:
    """Base class for user-defined Gooigi tasks.

    Subclasses should be decorated with ``@dataclass(frozen=True)`` and declare
    typed task parameters as dataclass fields (primitives, ``date``, ``datetime``,
    ``timedelta``, ``Path``, ``Enum``, ``list``, ``tuple``, ``dict``, ``T | None``,
    or nested dataclasses). Override ``config`` with a :class:`TaskConfig`
    instance to customize ``task_queue``, ``resources``, ``version``, retries,
    or timeouts without polluting task parameter names.
    """

    config: TaskConfig = TaskConfig()

    def requires(
        self,
    ) -> (
        Task
        | Sequence[Task]
        | Mapping[str, Task]
        | Awaitable[Task | Sequence[Task] | Mapping[str, Task]]
    ):
        """Return upstream task(s) that must complete before this task runs.

        May be overridden as either a synchronous ``def`` or an ``async def`` method.
        """
        return []

    def output(self) -> TaskOutput:
        """Return the :class:`Target` (or sequence/mapping of Targets) produced."""
        return None

    def input(self) -> Any:
        """Return the ``output()``(s) of ``self.requires()``, preserving structure."""
        deps = self.requires()
        if inspect.isawaitable(deps):
            if inspect.iscoroutine(deps):
                deps.close()
            raise TypeError(
                f"{type(self).__name__}.requires() is async; "
                "use `await self.ainput()` instead of `self.input()`"
            )
        return resolve_task_outputs(deps)

    async def ainput(self) -> Any:
        """Async variant of :meth:`input`, supporting both sync and ``async def requires()``."""
        deps = await _maybe_await(self.requires())
        return resolve_task_outputs(deps)

    def complete(self) -> bool | Awaitable[bool]:
        """Return ``True`` if all declared outputs already exist.

        May be overridden as either a synchronous ``def`` or an ``async def`` method.
        """
        return _targets_complete(self.output())

    def complete_for_version(
        self, expected_version: str | None
    ) -> bool | Awaitable[bool]:
        """Return ``True`` if outputs exist and match ``expected_version``."""
        if expected_version is None:
            return self.complete()
        return _targets_complete(self.output(), expected_version=expected_version)

    def record_output_version(self, version: str) -> Awaitable[None] | None:
        """Stamp ``version`` metadata onto all declared output targets."""
        for target in _iter_targets(self.output()):
            res = target.record_version(version)
            if inspect.isawaitable(res):
                if inspect.iscoroutine(res):
                    res.close()
                raise TypeError(
                    f"{type(target).__name__}.record_version() is async; "
                    "await it via Gooigi's async execution path"
                )
        return None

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
        Generator[Task | Sequence[Task] | Mapping[str, Task], Any, None]
        | AsyncGenerator[Task | Sequence[Task] | Mapping[str, Task], Any]
        | Coroutine[Any, Any, None]
        | None
    ):
        """Execute the task, optionally yielding dynamic upstream dependencies.

        May be overridden as a synchronous function, synchronous generator,
        ``async def`` coroutine, or ``async def`` async generator.

        Yielded dependencies release the worker activity slot and any held
        logical resources while ``DAGWorkflow`` runs them, then resume the task
        and send back their ``output()`` targets matching the yielded structure
        (e.g. ``a_out, b_out = yield [TaskA(...), TaskB(...)]``).
        """
        return None


class ExternalTask(Task):
    """A :class:`Task` representing data produced outside Gooigi.

    Subclasses implement :meth:`output` to check whether the external artifact
    exists. If it is missing when the pipeline runs, :meth:`run` raises
    :class:`RuntimeError` immediately rather than silently succeeding.
    """

    config: TaskConfig = TaskConfig(max_attempts=1)

    def run(self) -> None:
        raise RuntimeError(
            f"External target for {type(self).__name__} does not exist; "
            "ExternalTask cannot be executed."
        )


class WrapperTask(Task):
    """A :class:`Task` that groups upstream tasks without producing its own output.

    A ``WrapperTask`` is considered complete once every task returned by
    :meth:`requires` is complete. Its :meth:`run` method is a no-op.
    """

    def output(self) -> TaskOutput:
        return None

    def complete(self) -> bool | Awaitable[bool]:
        deps = self.requires()
        if inspect.isawaitable(deps):

            async def _check_async() -> bool:
                resolved = await deps
                tasks = list(_iter_tasks(resolved))
                for dep in tasks:
                    res = dep.complete()
                    if not bool(await _maybe_await(res)):
                        return False
                return True

            return _check_async()

        tasks = list(_iter_tasks(deps))
        for dep in tasks:
            res = dep.complete()
            if inspect.isawaitable(res):
                if inspect.iscoroutine(res):
                    res.close()
                raise TypeError(
                    f"{type(dep).__name__}.complete() is async; "
                    "await it via Gooigi's async execution path"
                )
            if not res:
                return False
        return True
