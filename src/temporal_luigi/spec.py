"""JSON-serializable wire format for Luigi tasks.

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

from temporal_luigi.task import LuigiTask, TaskConfig

_METADATA_FIELDS = frozenset({"config"})


@dataclass
class TaskSpec:
    """Serializable description of a :class:`LuigiTask` instance."""

    module: str
    class_name: str
    params: dict[str, Any] = field(default_factory=dict)
    config: TaskConfig = field(default_factory=TaskConfig)

    @classmethod
    def from_task(cls, task: LuigiTask) -> TaskSpec:
        """Serialize a :class:`LuigiTask` into a :class:`TaskSpec`."""
        task_cls = type(task)
        task_obj: Any = task
        if is_dataclass(task_obj):
            params = {
                f.name: getattr(task, f.name)
                for f in fields(task_obj)
                if f.name not in _METADATA_FIELDS
            }
        else:
            params = {k: v for k, v in vars(task).items() if k not in _METADATA_FIELDS}

        cfg = getattr(task, "config", TaskConfig())
        if not isinstance(cfg, TaskConfig):
            raise TypeError(
                f"Expected TaskConfig for {task_cls.__name__}.config, got {type(cfg).__name__}"
            )
        config_copy = TaskConfig(
            task_queue=cfg.task_queue,
            resources=dict(cfg.resources),
            version=cfg.version,
            max_attempts=cfg.max_attempts,
            timeout_seconds=cfg.timeout_seconds,
            heartbeat_timeout_seconds=cfg.heartbeat_timeout_seconds,
            retry_initial_interval_seconds=cfg.retry_initial_interval_seconds,
            retry_backoff_coefficient=cfg.retry_backoff_coefficient,
        )

        return cls(
            module=task_cls.__module__,
            class_name=task_cls.__name__,
            params=params,
            config=config_copy,
        )

    def instantiate(self) -> LuigiTask:
        """Dynamically import and reconstruct the :class:`LuigiTask` instance."""
        mod = importlib.import_module(self.module)
        task_cls = getattr(mod, self.class_name)

        kwargs: dict[str, Any] = dict(self.params)
        if is_dataclass(task_cls):
            init_field_names = {f.name for f in fields(task_cls) if f.init}
            if "config" in init_field_names:
                kwargs["config"] = TaskConfig(
                    task_queue=self.config.task_queue,
                    resources=dict(self.config.resources),
                    version=self.config.version,
                    max_attempts=self.config.max_attempts,
                    timeout_seconds=self.config.timeout_seconds,
                    heartbeat_timeout_seconds=self.config.heartbeat_timeout_seconds,
                    retry_initial_interval_seconds=self.config.retry_initial_interval_seconds,
                    retry_backoff_coefficient=self.config.retry_backoff_coefficient,
                )

        instance = task_cls(**kwargs)
        if not isinstance(instance, LuigiTask):
            raise TypeError(
                f"{self.module}.{self.class_name} is not a LuigiTask subclass"
            )
        return instance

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
