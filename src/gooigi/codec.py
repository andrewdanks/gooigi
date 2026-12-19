"""Slim zero-dependency stdlib parameter codec for :class:`Task` fields.

Converts core Python types (primitives, ``date``, ``datetime``, ``timedelta``,
``Path``, ``Enum``, ``T | None``, ``list``, ``tuple``, ``dict``, and nested
``@dataclass``) to and from canonical JSON-safe primitives for ``TaskSpec``,
deterministic ``task_id()`` hashing, CLI flags, and Web UI forms.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
from dataclasses import MISSING, fields, is_dataclass
from datetime import date, datetime, timedelta
from enum import Enum
import inspect
import json
from pathlib import PurePath
from types import UnionType
from typing import Any, Union, get_args, get_origin, get_type_hints

from gooigi.task import Task, TaskConfig

_METADATA_FIELDS = frozenset({"config"})


def encode_param(value: Any) -> Any:
    """Encode a task parameter value into a canonical JSON-safe primitive."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Enum):
        return encode_param(value.value)
    if isinstance(value, (int, float, str)):
        return value
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, PurePath):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        return {
            f.name: encode_param(getattr(value, f.name))
            for f in fields(value)
            if f.init
        }
    if isinstance(value, (list, tuple)):
        return [encode_param(item) for item in value]
    if isinstance(value, Mapping):
        return {str(encode_param(k)): encode_param(v) for k, v in value.items()}
    raise TypeError(
        f"Task parameter value of type {type(value).__name__!r} is not serializable"
    )


def _safe_type_hints(obj: Any) -> dict[str, Any]:
    try:
        return get_type_hints(obj)
    except Exception:
        return {}


def decode_param(value: Any, annotation: Any) -> Any:
    """Decode a JSON-safe parameter value according to ``annotation``."""
    if annotation in (Any, inspect.Parameter.empty, object):
        return value

    origin = get_origin(annotation)
    if origin in (Union, UnionType):
        args = get_args(annotation)
        if value is None:
            if type(None) in args:
                return None
            raise ValueError(f"None is not valid for {annotation}")
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            return decode_param(value, non_none[0])
        for branch in non_none:
            try:
                return decode_param(value, branch)
            except (TypeError, ValueError):
                continue
        raise ValueError(f"Value {value!r} does not match {annotation}")

    if value is None:
        raise ValueError(f"Expected {annotation}, got None")

    if annotation is bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str) and value.strip().lower() in ("true", "false"):
            return value.strip().lower() == "true"
        raise ValueError(f"Expected bool, got {value!r}")

    if annotation is int:
        if isinstance(value, bool):
            raise ValueError(f"Expected int, got bool {value!r}")
        if isinstance(value, int):
            return value
        if isinstance(value, str):
            return int(value)
        raise ValueError(f"Expected int, got {value!r}")

    if annotation is float:
        if isinstance(value, bool):
            raise ValueError(f"Expected float, got bool {value!r}")
        if isinstance(value, (int, float, str)):
            return float(value)
        raise ValueError(f"Expected float, got {value!r}")

    if annotation is str:
        if isinstance(value, str):
            return value
        raise ValueError(f"Expected str, got {type(value).__name__}: {value!r}")

    if annotation is datetime:
        if isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return datetime.fromisoformat(value)
        raise ValueError(f"Expected ISO-8601 datetime string, got {value!r}")

    if annotation is date:
        if isinstance(value, date) and not isinstance(value, datetime):
            return value
        if isinstance(value, str):
            return date.fromisoformat(value)
        raise ValueError(f"Expected ISO-8601 date string (YYYY-MM-DD), got {value!r}")

    if annotation is timedelta:
        if isinstance(value, timedelta):
            return value
        if not isinstance(value, bool) and isinstance(value, (int, float, str)):
            return timedelta(seconds=float(value))
        raise ValueError(f"Expected timedelta in seconds, got {value!r}")

    if isinstance(annotation, type) and issubclass(annotation, PurePath):
        if isinstance(value, (str, PurePath)):
            return annotation(value)
        raise ValueError(f"Expected path string, got {value!r}")

    if isinstance(annotation, type) and issubclass(annotation, Enum):
        if isinstance(value, annotation):
            return value
        try:
            return annotation(value)
        except ValueError:
            if isinstance(value, str) and value in annotation.__members__:
                return annotation[value]
        raise ValueError(f"Invalid value {value!r} for {annotation.__name__}")

    if isinstance(annotation, type) and is_dataclass(annotation):
        if isinstance(value, annotation):
            return value
        if not isinstance(value, Mapping):
            raise ValueError(f"Expected mapping for {annotation.__name__}")
        hints = _safe_type_hints(annotation)
        return annotation(
            **{k: decode_param(v, hints.get(k, Any)) for k, v in value.items()}
        )

    if origin in (list, Sequence):
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected list, got {type(value).__name__}")
        args = get_args(annotation)
        return [decode_param(v, args[0]) for v in value] if args else list(value)

    if origin is tuple:
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected tuple/list, got {type(value).__name__}")
        args = get_args(annotation)
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(decode_param(v, args[0]) for v in value)
        if args:
            if len(value) != len(args):
                raise ValueError(
                    f"Expected tuple of length {len(args)}, got {len(value)}"
                )
            return tuple(decode_param(v, a) for v, a in zip(value, args, strict=True))
        return tuple(value)

    if origin in (dict, Mapping):
        if not isinstance(value, Mapping):
            raise ValueError(f"Expected dict, got {type(value).__name__}")
        args = get_args(annotation)
        if len(args) == 2:
            return {
                decode_param(k, args[0]): decode_param(v, args[1])
                for k, v in value.items()
            }
        return dict(value)

    return value


def copy_task_config(cfg: TaskConfig) -> TaskConfig:
    """Return a defensive copy of a :class:`TaskConfig`."""
    return TaskConfig(
        task_queue=cfg.task_queue,
        resources=dict(cfg.resources),
        version=cfg.version,
        max_attempts=cfg.max_attempts,
        timeout_seconds=cfg.timeout_seconds,
        heartbeat_timeout_seconds=cfg.heartbeat_timeout_seconds,
        retry_initial_interval_seconds=cfg.retry_initial_interval_seconds,
        retry_backoff_coefficient=cfg.retry_backoff_coefficient,
        non_retryable_error_types=list(cfg.non_retryable_error_types),
        auto_heartbeat=cfg.auto_heartbeat,
        verify_complete=cfg.verify_complete,
    )


def instantiate_task_class(
    task_cls: type[Any],
    raw_params: Mapping[str, Any],
    *,
    config: TaskConfig | None = None,
) -> Task:
    """Instantiate ``task_cls`` from JSON-safe ``raw_params`` with type decoding."""
    if not isinstance(task_cls, type) or not issubclass(task_cls, Task):
        mod_name = getattr(task_cls, "__module__", "")
        cls_name = getattr(task_cls, "__name__", repr(task_cls))
        raise TypeError(f"{mod_name}.{cls_name} is not a Task subclass")

    cls_obj: Any = task_cls
    hints = (
        _safe_type_hints(task_cls)
        if is_dataclass(cls_obj)
        else _safe_type_hints(task_cls.__init__)
    )
    hints.pop("return", None)

    kwargs: dict[str, Any] = {}
    for key, val in raw_params.items():
        if key in _METADATA_FIELDS:
            continue
        try:
            kwargs[key] = decode_param(val, hints.get(key, Any))
        except (TypeError, ValueError) as err:
            raise ValueError(f"Invalid value for parameter {key!r}: {err}") from err

    if config is not None and is_dataclass(cls_obj):
        init_field_names = {f.name for f in fields(cls_obj) if f.init}
        if "config" in init_field_names:
            kwargs["config"] = copy_task_config(config)

    return task_cls(**kwargs)


def encode_default_value(value: Any) -> tuple[bool, Any]:
    """Best-effort encode a field default value for UI introspection."""
    if value is MISSING or value is inspect.Parameter.empty:
        return False, None
    try:
        encoded = encode_param(value)
        json.dumps(encoded)
    except (TypeError, ValueError):
        return False, None
    return True, encoded
