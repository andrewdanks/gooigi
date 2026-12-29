"""User-facing Gooigi task and target abstractions.

This module intentionally has ZERO imports from `temporalio`. Pipeline authors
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
from contextlib import contextmanager, suppress
from contextvars import ContextVar
from dataclasses import MISSING, dataclass, field
import hashlib
import inspect
import json
import os
from pathlib import Path
import tempfile
import threading
from types import MappingProxyType
from typing import IO, Any, Self
import uuid

type DynamicDeps = Task | Sequence[Task] | Mapping[str, Task]
"""Valid values yielded from a dynamic `Task.run()` generator."""

type TaskRun = Generator[DynamicDeps, Any, None]
"""Return type for a synchronous dynamic `Task.run()` generator (untyped send)."""

type AsyncTaskRun = AsyncGenerator[DynamicDeps, Any]
"""Return type for an `async def` dynamic `Task.run()` generator (untyped send)."""

type Yields[T] = Generator[DynamicDeps, T, None]
"""Return type for a synchronous dynamic `Task.run()` generator receiving `T`."""

type AsyncYields[T] = AsyncGenerator[DynamicDeps, T]
"""Return type for an `async def` dynamic `Task.run()` generator receiving `T`."""

ProgressUpdateCallback = Callable[[str | None, float | None, Any], None]
ProgressReaderCallback = Callable[[], dict[str, Any] | None]

_UNSET = object()

_PROGRESS_UPDATE: ContextVar[ProgressUpdateCallback | None] = ContextVar(
    "_gooigi_progress_update", default=None
)
_PROGRESS_READER: ContextVar[ProgressReaderCallback | None] = ContextVar(
    "_gooigi_progress_reader", default=None
)
_CANCEL_EVENT: ContextVar[threading.Event | None] = ContextVar(
    "_gooigi_cancel_event", default=None
)


@dataclass(frozen=True)
class TaskContext:
    """Execution metadata available inside `Task.run()` and lifecycle hooks.

    Populated by Gooigi workers and `gooigi.testing.run_local()` so tasks and
    alerting hooks can inspect retry attempts, workflow IDs, or dynamic yield
    waves without importing `temporalio`.

    Attributes:
        task_id: Canonical `TaskSpec.task_id()` for the running task.
        workflow_id: Temporal workflow ID (or `"local"` in in-process runs).
        run_id: Temporal workflow run ID, if available.
        task_queue: Temporal task queue executing this activity.
        attempt: 1-based execution attempt number.
        max_attempts: Configured maximum attempts (`0` or `None` means unlimited/unknown).
        wave: 0-based dynamic `yield` wave index (`0` on initial entry).
        is_final_attempt: `True` if a retryable failure on this attempt would
            exhaust retries (or retries are disabled).
    """

    task_id: str
    workflow_id: str | None = None
    run_id: str | None = None
    task_queue: str = "default"
    attempt: int = 1
    max_attempts: int | None = None
    wave: int = 0
    is_final_attempt: bool = True


_TASK_CONTEXT: ContextVar[TaskContext | None] = ContextVar(
    "_gooigi_task_context", default=None
)


def _capture_process_umask() -> int:
    try:
        current = os.umask(0o022)
        os.umask(current)
        return current
    except (AttributeError, OSError):  # pragma: no cover
        return 0o022


_PROCESS_UMASK: int = _capture_process_umask()
_DEFAULT_FILE_MODE: int = 0o666 & ~_PROCESS_UMASK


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

    Set `significant=False` for runtime tuning or environment fields (such as
    `batch_size`, `threads`, or `dry_run`) that should be passed to the task on
    workers without affecting its canonical `TaskSpec.task_id()`.

    Args:
        default: Default value for the dataclass field. Mutually exclusive with
            `default_factory`.
        default_factory: Zero-argument callable returning a default value.
            Mutually exclusive with `default`.
        significant: If `True` (default), the field participates in canonical
            `task_id()` hashing and deduplication. Set `False` to exclude it.
        repr: Passed through to `dataclasses.field(repr=...)`.
        compare: Passed through to `dataclasses.field(compare=...)`.
        metadata: Optional extra dataclass field metadata mapping.

    Returns:
        A `dataclasses.Field` descriptor with Gooigi metadata attached.

    Raises:
        ValueError: If both `default` and `default_factory` are provided.

    Example:
        ```python
        @dataclass(frozen=True)
        class TrainModel(gooigi.Task):
            run_date: datetime.date
            batch_size: int = gooigi.param(default=64, significant=False)
        ```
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
    cancel_event: threading.Event | None = None,
    task_context: TaskContext | None = None,
) -> Iterator[None]:
    """Bind callbacks for progress reporting, checkpoints, cancellation, and task context."""
    tok_update = _PROGRESS_UPDATE.set(on_update)
    tok_read = _PROGRESS_READER.set(on_read)
    tok_cancel = _CANCEL_EVENT.set(cancel_event)
    tok_ctx = _TASK_CONTEXT.set(task_context)
    try:
        yield
    finally:
        _PROGRESS_UPDATE.reset(tok_update)
        _PROGRESS_READER.reset(tok_read)
        _CANCEL_EVENT.reset(tok_cancel)
        _TASK_CONTEXT.reset(tok_ctx)


class Target(ABC):
    """Abstract base class representing a materialized output of a `Task`.

    Subclass `Target` for custom stores (databases, warehouses, APIs) and
    implement `exists()`.
    """

    @abstractmethod
    def exists(self) -> bool | Awaitable[bool]:
        """Return `True` if the target already exists and the task can be skipped.

        Subclasses may implement this as either a regular `def` or an
        `async def` method.
        """


class _AtomicFileProxy:
    """Shared file-like proxy base handling delegation and context-manager aborting."""

    def __init__(self, fh: Any) -> None:
        self._fh = fh
        self._closed = False
        self._aborted = False

    def __getattr__(self, name: str) -> Any:
        return getattr(self._fh, name)

    def __iter__(self) -> Iterator[Any]:
        return iter(self._fh)

    def __next__(self) -> Any:
        return next(self._fh)

    def __enter__(self) -> Self:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        if exc_type is not None:
            self._aborted = True
        self.close()

    def close(self) -> None:
        raise NotImplementedError


class _AtomicLocalFile(_AtomicFileProxy):
    """File-like proxy that stages writes in a sibling temp file and atomically replaces on close."""

    def __init__(
        self,
        dest: Path,
        tmp_path: Path,
        fh: IO[Any],
        *,
        exclusive: bool = False,
    ) -> None:
        super().__init__(fh)
        self._dest = dest
        self._tmp_path = tmp_path
        self._exclusive = exclusive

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


def _find_discardable_stream(fh: Any) -> Any | None:
    """Locate an underlying stream exposing `.discard()` (unwrapping `TextIOWrapper`)."""
    cur = fh
    seen: set[int] = set()
    while cur is not None and id(cur) not in seen:
        seen.add(id(cur))
        if hasattr(cur, "discard") and callable(cur.discard):
            return cur
        next_layer = getattr(cur, "buffer", None)
        if next_layer is None:
            next_layer = getattr(cur, "raw", None)
        cur = next_layer
    return None


class _AtomicFsspecFile(_AtomicFileProxy):
    """File-like proxy providing atomic write/abort semantics for `FsspecTarget`."""

    def __init__(
        self,
        fs: Any,
        dest: str,
        fh: Any,
        *,
        tmp_path: str | None = None,
    ) -> None:
        super().__init__(fh)
        self._fs = fs
        self._dest = dest
        self._tmp_path = tmp_path

    def close(self) -> None:
        if self._closed:
            return
        self._closed = True
        try:
            if self._aborted:
                discardable = (
                    _find_discardable_stream(self._fh)
                    if self._tmp_path is None
                    else None
                )
                if discardable is not None:
                    # Detach outer TextIOWrapper (if any) without flushing so
                    # buffered text is never committed to the object store.
                    if discardable is not self._fh and hasattr(self._fh, "detach"):
                        with suppress(Exception):
                            self._fh.detach()
                    discardable.discard()
                else:
                    self._fh.close()
                if self._tmp_path is not None:
                    try:
                        if self._fs.exists(self._tmp_path):
                            self._fs.rm(self._tmp_path)
                    except Exception:
                        pass
            else:
                if hasattr(self._fh, "flush"):
                    self._fh.flush()
                self._fh.close()
                if self._tmp_path is not None:
                    self._fs.mv(self._tmp_path, self._dest)
        except BaseException:
            if self._tmp_path is not None:
                try:
                    if self._fs.exists(self._tmp_path):
                        self._fs.rm(self._tmp_path)
                except Exception:
                    pass
            raise


@dataclass(frozen=True)
class LocalTarget(Target):
    """Filesystem-backed `Target` with atomic write helpers.

    `open("w")` (and `"wb"`, `"x"`, `"xb"`), `write_text()`, `write_bytes()`,
    `write_json()`, and `temporary_path()` write to a temporary sibling file
    and atomically `os.replace()` on clean close so crashed tasks never leave
    partial files that pass `exists()`. For distributed workers without a
    shared filesystem, use `FsspecTarget` or subclass `Target` for object
    storage (S3/GCS) or databases.

    Attributes:
        path: Local filesystem path to the target file.
    """

    path: str

    def exists(self) -> bool:
        """Return `True` if `self.path` exists on the local filesystem."""
        return Path(self.path).exists()

    @contextmanager
    def temporary_path(self) -> Iterator[Path]:
        """Yield a temporary sibling `Path` and atomically replace `self.path` on exit.

        If an exception exits the `with` block, the temporary file is deleted
        and `self.path` is left untouched.
        """
        dest = Path(self.path)
        dest.parent.mkdir(parents=True, exist_ok=True)
        fd, tmp_name = tempfile.mkstemp(
            prefix=f".{dest.name}.", suffix=".tmp", dir=str(dest.parent)
        )
        os.close(fd)
        tmp_path = Path(tmp_name)
        with suppress(OSError):
            os.chmod(tmp_path, _DEFAULT_FILE_MODE)
        try:
            yield tmp_path
            os.replace(tmp_path, dest)
        except BaseException:
            tmp_path.unlink(missing_ok=True)
            raise

    def open(self, mode: str = "r", **kwargs: Any) -> Any:
        """Open the target file, creating parent directories on write modes.

        Write (`"w"`/`"wb"`) and exclusive-create (`"x"`/`"xb"`) modes stage
        writes in a temporary sibling file and atomically replace `self.path`
        on clean close (matching classic Luigi). If an exception exits a `with`
        block, the temporary file is removed and `self.path` is left untouched.
        Append (`"a"`) and read/write (`"r+"`) modes open `self.path` directly.

        Args:
            mode: Standard Python file mode string (default `"r"`).
            **kwargs: Additional keyword arguments forwarded to `open()`.

        Returns:
            A file-like object (atomic proxy for write/exclusive modes).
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
            with suppress(OSError):
                os.chmod(tmp_path, _DEFAULT_FILE_MODE)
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
        """Read and return raw bytes from `self.path`."""
        return Path(self.path).read_bytes()

    def write_bytes(self, content: bytes) -> int:
        """Atomically write raw bytes to `self.path` via a temporary sibling file."""
        with self.temporary_path() as tmp:
            return tmp.write_bytes(content)

    def read_text(self, encoding: str = "utf-8") -> str:
        """Read and return decoded text from `self.path`."""
        return Path(self.path).read_text(encoding=encoding)

    def write_text(self, content: str, encoding: str = "utf-8") -> int:
        """Atomically write text to `self.path` via a temporary sibling file."""
        with self.temporary_path() as tmp:
            return tmp.write_text(content, encoding=encoding)

    def read_json(self, encoding: str = "utf-8") -> Any:
        """Read and JSON-decode the contents of `self.path`."""
        return json.loads(self.read_text(encoding=encoding))

    def write_json(self, data: Any, encoding: str = "utf-8") -> int:
        """Atomically JSON-encode and write `data` to `self.path`."""
        return self.write_text(json.dumps(data), encoding=encoding)


@dataclass(frozen=True)
class FsspecTarget(Target):
    """Cloud and remote filesystem `Target` powered by `fsspec`.

    Supports any URI protocol handled by installed `fsspec` backends (such as
    `s3://`, `gs://`, `az://`, `abfs://`, `sftp://`, or `memory://`). Install
    with `pip install 'gooigi[storage]'` plus the backend package (e.g. `s3fs`
    or `gcsfs`).

    On atomic-PUT object stores (`s3`, `s3a`, `gs`, `gcs`, `az`, `abfs`,
    `abfss`), writes stream directly and discard on exception. On rename-capable
    filesystems, writes stage in a sibling temp file and move into place on
    clean close.

    Attributes:
        path: Remote URI or filesystem path (e.g. `"s3://bucket/data.json"`).
        storage_options: Optional backend-specific keyword arguments passed to
            `fsspec.core.url_to_fs()` (stored as an immutable mapping).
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
            import fsspec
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
        """Return `True` if the remote object or file exists."""
        fs, fs_path = self._fs_and_path()
        # Invalidate fsspec's cached directory listings so long-lived Temporal
        # workers observe objects written by other workers immediately.
        invalidate = getattr(fs, "invalidate_cache", None)
        if callable(invalidate):
            with suppress(Exception):
                invalidate(fs_path)
        return bool(fs.exists(fs_path))

    def open(self, mode: str = "r", **kwargs: Any) -> Any:
        """Open the remote file via `fsspec` with atomic write semantics.

        Write (`"w"`/`"wb"`) and exclusive-create (`"x"`/`"xb"`) modes on
        rename-capable filesystems stage writes in a sibling temp file and move
        it into place on clean close. On object stores where single-PUT writes
        are atomic (`s3`, `gs`, `gcs`, `az`, `abfs`), writes stream directly
        and abort/discard on exception without committing. Note that exclusive
        create (`"x"`/`"xb"`) is best-effort on remote stores because `exists()`
        followed by upload/rename is not conditional (`If-None-Match`).

        Args:
            mode: File mode string (default `"r"`).
            **kwargs: Extra keyword arguments forwarded to `fs.open()`.

        Returns:
            A file-like object (atomic proxy for write/exclusive modes).
        """
        fs, fs_path = self._fs_and_path()
        is_atomic_put = self._protocol_name(fs) in _ATOMIC_PUT_PROTOCOLS
        if any(flag in mode for flag in ("w", "x")) and "a" not in mode:
            exclusive = "x" in mode
            if exclusive and fs.exists(fs_path):
                raise FileExistsError(f"File exists: {self.path}")
            tmp_mode = mode.replace("x", "w")
            if is_atomic_put:
                fh = fs.open(fs_path, mode=tmp_mode, **kwargs)
                return _AtomicFsspecFile(fs, fs_path, fh, tmp_path=None)

            if "/" in fs_path:
                parent, name = fs_path.rsplit("/", 1)
                if parent:
                    fs.makedirs(parent, exist_ok=True)
                tmp_path = f"{parent}/.{name}.{uuid.uuid4().hex[:8]}.tmp"
            else:
                tmp_path = f".{fs_path}.{uuid.uuid4().hex[:8]}.tmp"
            fh = fs.open(tmp_path, mode=tmp_mode, **kwargs)
            return _AtomicFsspecFile(fs, fs_path, fh, tmp_path=tmp_path)

        if (
            any(flag in mode for flag in ("a", "+"))
            and not is_atomic_put
            and "/" in fs_path
        ):
            parent = fs_path.rsplit("/", 1)[0]
            if parent:
                fs.makedirs(parent, exist_ok=True)
        return fs.open(fs_path, mode=mode, **kwargs)

    def read_bytes(self) -> bytes:
        """Read and return raw bytes from the remote target."""
        with self.open("rb") as fh:
            return bytes(fh.read())

    def write_bytes(self, content: bytes) -> int:
        """Write raw bytes atomically via `open("wb")`."""
        with self.open("wb") as fh:
            fh.write(content)
        return len(content)

    def read_text(self, encoding: str = "utf-8") -> str:
        """Read and return decoded text from the remote target."""
        with self.open("r", encoding=encoding) as fh:
            return str(fh.read())

    def write_text(self, content: str, encoding: str = "utf-8") -> int:
        """Write text atomically (single PUT on object stores, temp+rename elsewhere)."""
        self.write_bytes(content.encode(encoding))
        return len(content)

    def read_json(self, encoding: str = "utf-8") -> Any:
        """Read and JSON-decode the remote target."""
        return json.loads(self.read_text(encoding=encoding))

    def write_json(self, data: Any, encoding: str = "utf-8") -> int:
        """Atomically JSON-encode and write `data` to the remote target."""
        return self.write_text(json.dumps(data), encoding=encoding)


TaskOutput = Target | Sequence[Target] | Mapping[str, Target] | None
TaskDependency = "Task | Sequence[Task] | Mapping[str, Task]"


def resolve_task_outputs(value: Any) -> Any:
    """Recursively mirror a `Task` (or nested lists/tuples/dicts) with `output()` values."""
    if value is None:
        return None
    if isinstance(value, Task):
        return value.output()
    if isinstance(value, list):
        return [resolve_task_outputs(t) for t in value]
    if isinstance(value, tuple):
        return tuple(resolve_task_outputs(t) for t in value)
    if isinstance(value, Mapping):
        return {k: resolve_task_outputs(t) for k, t in value.items()}
    raise TypeError(
        "Expected Task, Sequence[Task], or Mapping[str, Task], "
        f"got {type(value).__name__}"
    )


def _iter_nested(value: Any, leaf_type: Any, type_label: str) -> Iterator[Any]:
    if value is None:
        return
    if isinstance(value, leaf_type):
        yield value
        return
    if isinstance(value, (list, tuple)):
        for item in value:
            yield from _iter_nested(item, leaf_type, type_label)
        return
    if isinstance(value, Mapping):
        for item in value.values():
            yield from _iter_nested(item, leaf_type, type_label)
        return
    raise TypeError(
        f"Expected {type_label}, Sequence[{type_label}], Mapping[str, {type_label}], or None; "
        f"got {type(value).__name__}"
    )


def _iter_targets(target: Any) -> Iterator[Target]:
    return _iter_nested(target, Target, "Target")


def _iter_tasks(value: Any) -> Iterator[Task]:
    return _iter_nested(value, Task, "Task")


async def _maybe_await(value: Any) -> Any:
    if inspect.isawaitable(value):
        return await value
    return value


def _targets_complete(target: Any) -> bool:
    if target is None:
        return False
    targets = list(_iter_targets(target))
    if not targets:
        return False
    for t in targets:
        res = t.exists()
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


async def _targets_complete_async(target: Any) -> bool:
    if target is None:
        return False
    targets = list(_iter_targets(target))
    if not targets:
        return False
    for t in targets:
        if not bool(await _maybe_await(t.exists())):
            return False
    return True


def _targets_have_async_check(target: Any) -> bool:
    return any(inspect.iscoroutinefunction(t.exists) for t in _iter_targets(target))


class _FrozenDict(dict[str, int]):
    """Immutable `dict` subclass that stays JSON-serializable for Temporal payloads."""

    def _readonly(self, *args: Any, **kwargs: Any) -> Any:
        raise TypeError("TaskConfig.resources is immutable")

    __setitem__ = _readonly
    __delitem__ = _readonly
    pop = _readonly
    popitem = _readonly
    clear = _readonly
    update = _readonly
    setdefault = _readonly
    __ior__ = _readonly


@dataclass(frozen=True)
class TaskConfig:
    """Scheduling, retry, and timeout policy for a `Task`.

    Attach a `TaskConfig` to a task class as an unannotated class attribute
    `config = gooigi.TaskConfig(...)` so dataclass field ordering is
    unaffected, or declare `config: gooigi.TaskConfig = field(default_factory=...)`
    after required fields if you need per-instance config overrides.

    Attributes:
        task_queue: Dedicated Temporal task queue to route this task's
            activities to (e.g. `"gpu"`). When `None`, inherits the workflow's
            task queue.
        resources: Cluster-wide logical resource units required while `run()`
            executes (e.g. `{"postgres": 1, "gpu": 1}`). Enforced atomically by
            `ResourceManagerWorkflow`.
        max_attempts: Maximum attempts for this task's `run()` activity. When
            `None`, inherits the DAG run default (`run_task(..., max_attempts=1)`).
        timeout_seconds: Start-to-close timeout in seconds for `run()`. When
            `None`, inherits the DAG run default (`activity_timeout_seconds=3600`).
        heartbeat_timeout_seconds: Maximum seconds allowed between Temporal
            activity heartbeats before Temporal assumes the worker died. When
            `None`, inherits the DAG run default (`heartbeat_timeout_seconds=30`).
        retry_initial_interval_seconds: Initial backoff delay in seconds before
            the first retry (default `1.0`).
        retry_backoff_coefficient: Exponential backoff multiplier applied
            between retries (default `2.0`).
        non_retryable_error_types: Exception class names that fail immediately
            without retrying (e.g. `("ValueError",)`).
        auto_heartbeat: If `True` (default), Gooigi sends periodic background
            heartbeats automatically while `run()` executes.
        verify_complete: If `True` (default), Gooigi verifies `complete()` is
            `True` after `run()` finishes and raises `IncompleteTargetError`
            (non-retryable) if the declared output target was not materialized.
    """

    task_queue: str | None = None
    resources: Mapping[str, int] = field(default_factory=dict)
    max_attempts: int | None = None
    timeout_seconds: int | None = None
    heartbeat_timeout_seconds: int | None = None
    retry_initial_interval_seconds: float = 1.0
    retry_backoff_coefficient: float = 2.0
    non_retryable_error_types: Sequence[str] = field(default_factory=tuple)
    auto_heartbeat: bool = True
    verify_complete: bool = True

    def __post_init__(self) -> None:
        object.__setattr__(self, "resources", _FrozenDict(dict(self.resources)))
        object.__setattr__(
            self,
            "non_retryable_error_types",
            tuple(self.non_retryable_error_types),
        )

    def __hash__(self) -> int:
        return hash(
            (
                self.task_queue,
                tuple(sorted(self.resources.items())),
                self.max_attempts,
                self.timeout_seconds,
                self.heartbeat_timeout_seconds,
                self.retry_initial_interval_seconds,
                self.retry_backoff_coefficient,
                tuple(self.non_retryable_error_types),
                self.auto_heartbeat,
                self.verify_complete,
            )
        )


class Task:
    """Base class for user-defined Gooigi tasks.

    Subclasses should be decorated with `@dataclass(frozen=True)` and declare
    typed task parameters as dataclass fields (primitives, `date`, `datetime`,
    `timedelta`, `Path`, `UUID`, `Decimal`, `Enum`, `list`, `tuple`, `set`,
    `frozenset`, `dict`, `T | None`, or nested dataclasses).

    Override `config` with an unannotated class attribute
    `config = TaskConfig(...)` to customize `task_queue`, `resources`, retries,
    or timeouts without affecting dataclass field ordering (or annotate
    `config: TaskConfig = field(default_factory=...)` after required fields for
    per-instance overrides).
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

        May be overridden as either a synchronous `def` or an `async def`
        method. Return a single `Task`, a list/tuple of tasks, or a dict
        mapping names to tasks; `input()` / `ainput()` mirrors that exact shape
        with each task's `output()`.
        """
        return []

    def output(self) -> TaskOutput:
        """Return the `Target` (or sequence/mapping of `Target`s) produced by this task."""
        return None

    def fingerprint(self, *, length: int = 12) -> str:
        """Return a deterministic short hash of this task and its upstream `requires()` DAG.

        Combines this task's canonical `TaskSpec.task_id()` (module, class, and
        significant parameters—such as a `version: str` field) with the
        fingerprints of all static upstream tasks returned by `requires()`.
        List/tuple dependencies are order-insensitive, while dict/mapping
        dependencies preserve key names so swapping named inputs produces a
        distinct fingerprint. Embed the result in `output()` paths or table
        names for cascading cache invalidation whenever any upstream parameter
        or version changes.

        Args:
            length: Hex digest prefix length between `1` and `64` (default `12`).

        Raises:
            ValueError: If `length` is out of range or a cycle is detected in
                `requires()`.
            TypeError: If this task or any upstream dependency implements
                `async def requires()`.
        """
        if not 1 <= length <= 64:
            raise ValueError(f"length must be between 1 and 64, got {length}")

        cached = getattr(self, "_fingerprint_cache", None)
        if isinstance(cached, str):
            return cached[:length]

        from gooigi.spec import TaskSpec

        memo: dict[str, str] = {}
        visiting: set[str] = set()

        def _hash_dep_structure(value: Any) -> Any:
            if value is None:
                return None
            if isinstance(value, Task):
                return _compute(value)
            if isinstance(value, (list, tuple)):
                deduped: dict[str, Any] = {}
                for item in value:
                    hashed = _hash_dep_structure(item)
                    key = json.dumps(hashed, sort_keys=True, separators=(",", ":"))
                    deduped[key] = hashed
                return [deduped[k] for k in sorted(deduped)]
            if isinstance(value, Mapping):
                return {str(k): _hash_dep_structure(v) for k, v in value.items()}
            raise TypeError(
                "Expected Task, Sequence[Task], Mapping[str, Task], or None; "
                f"got {type(value).__name__}"
            )

        def _compute(task: Task) -> str:
            tid = TaskSpec.from_task(task).task_id()
            if tid in memo:
                return memo[tid]
            if tid in visiting:
                raise ValueError(f"Cycle detected while fingerprinting {tid}")
            visiting.add(tid)
            try:
                deps: Any = task.requires()
                if inspect.isawaitable(deps):
                    if inspect.iscoroutine(deps):
                        deps.close()
                    raise TypeError(
                        f"{type(task).__name__}.requires() is async; "
                        "Task.fingerprint() only supports synchronous requires()"
                    )
                if deps is None:
                    dep_repr: Any = []
                elif isinstance(deps, Task):
                    dep_repr = [_compute(deps)]
                else:
                    dep_repr = _hash_dep_structure(deps)
                payload = json.dumps(
                    {"task_id": tid, "deps": dep_repr},
                    sort_keys=True,
                    separators=(",", ":"),
                )
                digest = hashlib.sha256(payload.encode("utf-8")).hexdigest()
                memo[tid] = digest
                return digest
            finally:
                visiting.discard(tid)

        full_digest = _compute(self)
        dc_params = getattr(type(self), "__dataclass_params__", None)
        if dc_params is not None and getattr(dc_params, "frozen", False):
            with suppress(AttributeError, TypeError):
                object.__setattr__(self, "_fingerprint_cache", full_digest)
        return full_digest[:length]

    def input(self) -> Any:
        """Return the `output()`(s) of `self.requires()`, preserving structure.

        Raises:
            TypeError: If `requires()` is implemented as `async def` (use
                `await self.ainput()` instead).
        """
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
        """Async variant of `input()`, supporting both sync and `async def requires()`."""
        deps = await _maybe_await(self.requires())
        return resolve_task_outputs(deps)

    def complete(self) -> bool | Awaitable[bool]:
        """Return `True` if all declared outputs already exist.

        May be overridden as either a synchronous `def` or an `async def` method.
        """
        output = self.output()
        if _targets_have_async_check(output):
            return _targets_complete_async(output)
        return _targets_complete(output)

    def set_status_message(self, message: str) -> None:
        """Report a live status message surfaced via Temporal Activity Heartbeats.

        Args:
            message: Human-readable status text shown in the Gooigi Web UI.
        """
        cb = _PROGRESS_UPDATE.get()
        if cb is not None:
            cb(message, None, _UNSET)

    def set_progress_percentage(self, percentage: float) -> None:
        """Report live progress (`0.0` to `100.0`) via Temporal Activity Heartbeats.

        Args:
            percentage: Completion percentage between `0.0` and `100.0`.
        """
        cb = _PROGRESS_UPDATE.get()
        if cb is not None:
            cb(None, float(percentage), _UNSET)

    def set_checkpoint(self, checkpoint: Any) -> None:
        """Persist JSON-serializable checkpoint data into Temporal Heartbeat details.

        Survives retries and dynamic `yield` waves; read it back with
        `get_last_checkpoint()`.

        Args:
            checkpoint: Any JSON-serializable value representing resumable state.
        """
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
        """Return the last persisted checkpoint from a previous attempt, or `default`.

        Args:
            default: Value returned when no checkpoint has been recorded yet.
        """
        progress = self.get_last_progress()
        if progress is None or "checkpoint" not in progress:
            return default
        return progress["checkpoint"]

    def is_cancelled(self) -> bool:
        """Return `True` if the Temporal Activity running this task was cancelled.

        Synchronous tasks executed in a worker thread pool cannot be forcibly
        interrupted by Python; long-running sync loops should poll
        `self.is_cancelled()` periodically and exit cleanly when `True`.
        """
        ev = _CANCEL_EVENT.get()
        return ev.is_set() if ev is not None else False

    def execution_context(self) -> TaskContext | None:
        """Return execution metadata for the current run (`attempt`, `workflow_id`, etc.).

        Returns `None` when called outside a Gooigi worker or `gooigi.testing.run_local()`.
        """
        return _TASK_CONTEXT.get()

    def run(
        self,
    ) -> TaskRun | AsyncTaskRun | Coroutine[Any, Any, None] | None:
        """Execute the task, optionally yielding dynamic upstream dependencies.

        May be overridden as a synchronous function, synchronous generator,
        `async def` coroutine, or `async def` async generator. For generator
        overrides, use the `TaskRun` / `AsyncTaskRun` (or typed `Yields[T]` /
        `AsyncYields[T]`) return-type aliases.

        Yielded dependencies release the worker activity slot and any held
        logical resources while `DAGWorkflow` runs them, then resume the task
        and send back their `output()` targets matching the yielded structure
        (e.g. `a_out, b_out = yield [TaskA(...), TaskB(...)]`).
        """
        return None

    def before_run(self) -> Awaitable[None] | None:
        """Optional hook called right before `run()` executes (sync or `async def`).

        Runs inside the Temporal Activity worker after acquiring any declared
        logical resources and passing the `complete()` check (note: invoked on
        each dynamic `yield` wave as well; inspect `self.execution_context().wave`
        if you only want wave `0`). Errors raised by this hook are logged and
        do not prevent `run()` from executing.
        """
        return None

    def after_run(self) -> Awaitable[None] | None:
        """Optional hook called after `run()` finishes and output verification passes.

        Only invoked when `run()` completes (`done=True`), not when suspending
        on dynamic `yield` dependencies. Errors are logged and suppressed so a
        notification hook cannot fail an already-completed task.
        """
        return None

    def on_retry(self, error: BaseException) -> Awaitable[None] | None:
        """Optional hook called when `run()` fails and Temporal will retry the attempt.

        Unlike `on_failure()`, this hook fires only on non-final retryable
        attempts so transient glitches can be logged without paging on-call.
        Inspect `self.execution_context()` for `attempt` / `max_attempts`.
        Hook errors are logged and suppressed so retry semantics are preserved.
        """
        return None

    def on_failure(self, error: BaseException) -> Awaitable[None] | None:
        """Optional hook called when `run()` fails on its final attempt (sync or `async def`).

        Fires only when retries are exhausted or the error is non-retryable
        (for transient retry attempts, override `on_retry()` instead). Useful
        for Slack/PagerDuty/webhook alerting or audit logging. Hook errors are
        logged and suppressed so the original exception is always preserved.
        """
        return None

    def on_timeout(self, error: BaseException) -> Awaitable[None] | None:
        """Optional hook called when `run()` fails due to a Temporal timeout (sync or `async def`).

        Fires once after retries are exhausted on `StartToClose` or `Heartbeat`
        timeouts — even if the timed-out worker died or was blocked in
        non-cooperative code — because `DAGWorkflow` dispatches the notification
        to any healthy worker. Hook errors are logged and suppressed.
        """
        return None


class ExternalTask(Task):
    """A `Task` representing data produced outside Gooigi.

    Subclasses implement `output()` to check whether the external artifact
    exists. If it is missing when the pipeline runs, `run()` raises
    `RuntimeError` immediately (`max_attempts=1`) rather than silently
    succeeding.
    """

    config: TaskConfig = TaskConfig(max_attempts=1)

    def run(self) -> None:
        raise RuntimeError(
            f"External target for {type(self).__name__} does not exist; "
            "ExternalTask cannot be executed."
        )


class WrapperTask(Task):
    """A `Task` that groups upstream tasks without producing its own output.

    A `WrapperTask` is considered complete once every task returned by
    `requires()` is complete. Its `run()` method is a no-op.
    """

    def output(self) -> TaskOutput:
        return None

    def complete(self) -> bool | Awaitable[bool]:
        deps = self.requires()
        if inspect.isawaitable(deps):

            async def _check_async() -> bool:
                resolved = await deps
                for dep in _iter_tasks(resolved):
                    if not bool(await _maybe_await(dep.complete())):
                        return False
                return True

            return _check_async()

        tasks = list(_iter_tasks(deps))
        for idx, dep in enumerate(tasks):
            res = dep.complete()
            if inspect.isawaitable(res):

                async def _finish_async(
                    first: Awaitable[bool], remaining: Sequence[Task]
                ) -> bool:
                    if not bool(await first):
                        return False
                    for rem in remaining:
                        if not bool(await _maybe_await(rem.complete())):
                            return False
                    return True

                return _finish_async(res, tasks[idx + 1 :])
            if not res:
                return False
        return True
