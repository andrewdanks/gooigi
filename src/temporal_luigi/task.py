"""User-facing Luigi task and target abstractions.

This module intentionally has **zero** imports from `temporalio`. Pipeline
authors write ordinary Python dataclasses without worrying about Temporal
determinism, serialization, or replay semantics.
"""

from __future__ import annotations

from abc import ABC, abstractmethod
from collections.abc import Generator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from types import MappingProxyType
from typing import IO, Any


class Target(ABC):
    """Represents a materialized output produced by a `LuigiTask`."""

    @abstractmethod
    def exists(self) -> bool:
        """Return `True` if the target already exists and the task can be skipped."""


@dataclass(frozen=True)
class LocalTarget(Target):
    """A filesystem-backed `Target`."""

    path: str

    def exists(self) -> bool:
        """Return `True` if the backing file or directory exists on disk."""
        return Path(self.path).exists()

    def open(self, mode: str = "r", **kwargs: Any) -> IO[Any]:
        """Open the target file, creating parent directories on write modes."""
        target_path = Path(self.path)
        if any(flag in mode for flag in ("w", "a", "x", "+")):
            target_path.parent.mkdir(parents=True, exist_ok=True)
        return target_path.open(mode, **kwargs)

    def read_text(self, encoding: str = "utf-8") -> str:
        """Read and return the file contents as a decoded string."""
        return Path(self.path).read_text(encoding=encoding)

    def write_text(self, content: str, encoding: str = "utf-8") -> int:
        """Write text to the target file, creating parent directories as needed."""
        target_path = Path(self.path)
        target_path.parent.mkdir(parents=True, exist_ok=True)
        return target_path.write_text(content, encoding=encoding)


class LuigiTask:
    """Base class for user-defined Luigi tasks.

    Subclasses should be decorated with `@dataclass(frozen=True)` and declare
    JSON-serializable parameters as dataclass fields. Tasks may override
    `task_queue` or `resources` as dataclass fields, class attributes, or
    properties.
    """

    task_queue: str = "default"
    resources: Mapping[str, int] = MappingProxyType({})

    def requires(self) -> LuigiTask | Sequence[LuigiTask]:
        """Return upstream task(s) that must complete before this task runs."""
        return []

    def output(self) -> Target | None:
        """Return the `Target` produced by this task, if any."""
        return None

    def complete(self) -> bool:
        """Return `True` if this task's work is already complete."""
        target = self.output()
        if target is None:
            return False
        return target.exists()

    def run(self) -> Generator[LuigiTask | Sequence[LuigiTask], None, None] | None:
        """Execute the task, optionally yielding dynamic upstream dependencies."""
        return None
