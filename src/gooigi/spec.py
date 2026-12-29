"""JSON-serializable wire format for Gooigi tasks.

Temporal Workflows never import or instantiate arbitrary user task classes
directly. Instead, tasks cross the Workflow/Activity boundary as `TaskSpec`
values and are instantiated exclusively inside Activities.
"""

from __future__ import annotations

from collections.abc import Mapping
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
from gooigi.task import ExternalTask, Task, TaskConfig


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
        is_external: `True` if this task subclasses `ExternalTask` (never
            force-executed even when `force_upstream=True`).
    """

    module: str
    class_name: str
    params: dict[str, Any] = field(default_factory=dict)
    config: TaskConfig = field(default_factory=TaskConfig)
    insignificant_params: list[str] = field(default_factory=list)
    is_external: bool = False
    has_on_timeout: bool = False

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
            is_external=isinstance(task, ExternalTask),
            has_on_timeout=task_cls.on_timeout is not Task.on_timeout,
        )

    @classmethod
    def from_dict(cls, raw: Any) -> TaskSpec | None:
        """Decode a serialized `TaskSpec` mapping (supporting legacy shapes).

        Returns `None` if `raw` is not a `TaskSpec` or valid mapping containing
        string `module` and `class_name` fields.
        """
        if isinstance(raw, cls):
            return raw
        if not isinstance(raw, Mapping):
            return None
        module = raw.get("module")
        class_name = raw.get("class_name")
        if not isinstance(module, str) or not isinstance(class_name, str):
            return None

        params_raw = raw.get("params")
        params = dict(params_raw) if isinstance(params_raw, Mapping) else {}

        def _opt_int(val: Any) -> int | None:
            if val is None or isinstance(val, bool):
                return None
            if isinstance(val, int):
                return val
            if isinstance(val, (float, str)):
                try:
                    return int(val)
                except ValueError:
                    return None
            return None

        def _resources_dict(val: Any) -> dict[str, int]:
            if not isinstance(val, Mapping):
                return {}
            out: dict[str, int] = {}
            for k, v in val.items():
                parsed = _opt_int(v)
                if parsed is not None:
                    out[str(k)] = parsed
            return out

        def _float_val(val: Any, default: float) -> float:
            if isinstance(val, bool) or val is None:
                return default
            if isinstance(val, (int, float, str)):
                try:
                    return float(val)
                except ValueError:
                    return default
            return default

        cfg_raw = raw.get("config")
        if isinstance(cfg_raw, Mapping):
            nre_raw = cfg_raw.get("non_retryable_error_types")
            raw_tq = cfg_raw.get("task_queue")
            cfg = TaskConfig(
                task_queue=str(raw_tq) if raw_tq is not None else None,
                resources=_resources_dict(cfg_raw.get("resources")),
                max_attempts=_opt_int(cfg_raw.get("max_attempts")),
                timeout_seconds=_opt_int(cfg_raw.get("timeout_seconds")),
                heartbeat_timeout_seconds=_opt_int(
                    cfg_raw.get("heartbeat_timeout_seconds")
                ),
                retry_initial_interval_seconds=_float_val(
                    cfg_raw.get("retry_initial_interval_seconds"), 1.0
                ),
                retry_backoff_coefficient=_float_val(
                    cfg_raw.get("retry_backoff_coefficient"), 2.0
                ),
                non_retryable_error_types=[str(x) for x in nre_raw]
                if isinstance(nre_raw, list)
                else [],
                auto_heartbeat=bool(cfg_raw.get("auto_heartbeat", True)),
                verify_complete=bool(cfg_raw.get("verify_complete", True)),
            )
        else:
            raw_legacy_tq = raw.get("task_queue")
            cfg = TaskConfig(
                task_queue=str(raw_legacy_tq) if raw_legacy_tq is not None else None,
                resources=_resources_dict(raw.get("resources")),
            )

        insig_raw = raw.get("insignificant_params")
        insignificant_params = (
            [str(x) for x in insig_raw] if isinstance(insig_raw, list) else []
        )

        return cls(
            module=module,
            class_name=class_name,
            params=params,
            config=cfg,
            insignificant_params=insignificant_params,
            is_external=bool(raw.get("is_external", False)),
            has_on_timeout=bool(raw.get("has_on_timeout", False)),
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

    def task_id(self, *, digest_length: int = 16) -> str:
        """Return a canonical, deterministic identifier for this task and significant params.

        Parameters are canonicalized via JSON serialization (`sort_keys=True`).
        `float`-annotated fields coerce `int` values to `float` during
        `from_task()`, while `tuple` and `list` both serialize as JSON arrays
        and dict keys are coerced to strings.

        Args:
            digest_length: Hex digest prefix length between `1` and `64`
                (default `16`, i.e. 64 bits).
        """
        if not 1 <= digest_length <= 64:
            raise ValueError(
                f"digest_length must be between 1 and 64, got {digest_length}"
            )
        canonical = json.dumps(
            self.significant_params(),
            sort_keys=True,
            separators=(",", ":"),
            allow_nan=False,
        )
        digest = hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:digest_length]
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
