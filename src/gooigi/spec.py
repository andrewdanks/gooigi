"""JSON-serializable wire format for Gooigi tasks.

Temporal Workflows never import or instantiate arbitrary user task classes
directly. Instead, tasks cross the Workflow/Activity boundary as `TaskSpec`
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
    _safe_type_hints,
    copy_task_config,
    encode_param,
    instantiate_task_class,
)
from gooigi.task import Task, TaskConfig


@dataclass
class TaskSpec:
    """Serializable description of a `Task` instance.

    Attributes:
        module: Fully qualified Python module path defining the task class.
        class_name: Name of the `Task` subclass inside `module`.
        params: Canonical JSON-safe dictionary of task parameters.
        config: Scheduling, retry, timeout, and versioning `TaskConfig`.
        insignificant_params: Sorted parameter names marked with
            `param(significant=False)` that are excluded from `task_id()`.
    """

    module: str
    class_name: str
    params: dict[str, Any] = field(default_factory=dict)
    config: TaskConfig = field(default_factory=TaskConfig)
    insignificant_params: list[str] = field(default_factory=list)

    @classmethod
    def from_task(cls, task: Task) -> TaskSpec:
        """Serialize a `Task` instance into a JSON-safe `TaskSpec`.

        Args:
            task: Instantiated `Task` subclass.

        Returns:
            A `TaskSpec` ready to pass across Temporal Workflow/Activity boundaries.

        Raises:
            TypeError: If `task.config` is not a `TaskConfig` or a parameter
                value is not serializable.
        """
        task_cls = type(task)
        task_obj: Any = task
        insignificant: list[str] = []
        if is_dataclass(task_obj):
            hints = _safe_type_hints(task_cls)
            params: dict[str, Any] = {}
            for f in fields(task_obj):
                if not f.init or f.name in _METADATA_FIELDS:
                    continue
                val = getattr(task, f.name)
                params[f.name] = encode_param(val, hints.get(f.name, Any))
                if f.metadata.get("significant") is False:
                    insignificant.append(f.name)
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
            insignificant_params=sorted(insignificant),
        )

    def instantiate(self) -> Task:
        """Dynamically import and reconstruct the `Task` instance."""
        mod = importlib.import_module(self.module)
        task_cls = getattr(mod, self.class_name)
        return instantiate_task_class(task_cls, self.params, config=self.config)

    def significant_params(self) -> dict[str, Any]:
        """Return only the parameters that contribute to task identity."""
        if not self.insignificant_params:
            return dict(self.params)
        excluded = set(self.insignificant_params)
        return {k: v for k, v in self.params.items() if k not in excluded}

    def task_id(self) -> str:
        """Return a canonical, deterministic identifier for this task and significant params.

        Parameters are canonicalized via JSON serialization (`sort_keys=True`).
        `float`-annotated fields coerce `int` values to `float` during
        `from_task()`, while `tuple` and `list` both serialize as JSON arrays
        and dict keys are coerced to strings.
        """
        canonical = json.dumps(
            self.significant_params(),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:12]
        return f"{self.module}.{self.class_name}:{digest}"

    def display_name(self, max_len: int = 80) -> str:
        """Return a concise human-readable label for Temporal UI summaries.

        Args:
            max_len: Maximum character length before truncating with `…`.

        Returns:
            Formatted label such as `FetchBoxScore(game_id='202601')`.
        """
        shown = self.significant_params()
        if not shown:
            return f"{self.class_name}()"
        formatted = ", ".join(f"{k}={v!r}" for k, v in sorted(shown.items()))
        label = f"{self.class_name}({formatted})"
        if len(label) > max_len:
            return f"{label[: max_len - 1]}…"
        return label
