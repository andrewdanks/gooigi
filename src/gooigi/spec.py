"""JSON-serializable wire format for Gooigi tasks.

Temporal Workflows never import or instantiate arbitrary user task classes
directly. Instead, tasks cross the Workflow/Activity boundary as ``TaskSpec``
values and are instantiated exclusively inside Activities.
"""

from __future__ import annotations

from dataclasses import dataclass, field, fields, is_dataclass
import hashlib
import importlib
import json
from typing import Any

from gooigi.codec import (
    _METADATA_FIELDS,
    copy_task_config,
    encode_param,
    instantiate_task_class,
)
from gooigi.task import Task, TaskConfig


@dataclass
class TaskSpec:
    """Serializable description of a :class:`Task` instance."""

    module: str
    class_name: str
    params: dict[str, Any] = field(default_factory=dict)
    config: TaskConfig = field(default_factory=TaskConfig)

    @classmethod
    def from_task(cls, task: Task) -> TaskSpec:
        """Serialize a :class:`Task` into a JSON-safe :class:`TaskSpec`."""
        task_cls = type(task)
        task_obj: Any = task
        if is_dataclass(task_obj):
            params = {
                f.name: encode_param(getattr(task, f.name))
                for f in fields(task_obj)
                if f.init and f.name not in _METADATA_FIELDS
            }
        else:
            params = {
                k: encode_param(v)
                for k, v in vars(task).items()
                if k not in _METADATA_FIELDS
            }

        cfg = getattr(task, "config", TaskConfig())
        if not isinstance(cfg, TaskConfig):
            raise TypeError(
                f"Expected TaskConfig for {task_cls.__name__}.config, got {type(cfg).__name__}"
            )
        config_copy = copy_task_config(cfg)

        return cls(
            module=task_cls.__module__,
            class_name=task_cls.__name__,
            params=params,
            config=config_copy,
        )

    def instantiate(self) -> Task:
        """Dynamically import and reconstruct the :class:`Task` instance."""
        mod = importlib.import_module(self.module)
        task_cls = getattr(mod, self.class_name)
        return instantiate_task_class(task_cls, self.params, config=self.config)

    def task_id(self) -> str:
        """Return a canonical, deterministic identifier for this task and params."""
        canonical = json.dumps(self.params, sort_keys=True, separators=(",", ":"))
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
        return f"{self.module}.{self.class_name}:{digest}"

    def display_name(self, max_len: int = 80) -> str:
        """Return a concise human-readable label for Temporal UI summaries."""
        if not self.params:
            return f"{self.class_name}()"
        formatted = ", ".join(f"{k}={v!r}" for k, v in sorted(self.params.items()))
        label = f"{self.class_name}({formatted})"
        if len(label) > max_len:
            return f"{label[: max_len - 1]}…"
        return label
