"""Zero-dependency stdlib parameter codec for :class:`LuigiTask` fields.

Converts rich Python parameter types (``date``, ``datetime``, ``time``,
``timedelta``, ``Path``, ``UUID``, ``Decimal``, ``Enum``, ``Literal``, typed
collections, nested ``@dataclass`` instances, and duck-typed Pydantic v2
models) to and from canonical JSON-safe primitives for ``TaskSpec.params``,
deterministic ``task_id()`` hashing, CLI flags, and Web UI forms.
"""

from __future__ import annotations

from collections.abc import (
    Mapping,
    MutableMapping,
    MutableSequence,
    MutableSet,
    Sequence,
)
from collections.abc import Set as AbstractSet
from dataclasses import MISSING, fields, is_dataclass
from datetime import date, datetime, time, timedelta
from decimal import Decimal, InvalidOperation
from enum import Enum
import inspect
import json
from pathlib import PurePath
import re
from types import UnionType
from typing import Annotated, Any, Literal, Union, get_args, get_origin, get_type_hints
from uuid import UUID

from temporal_luigi.task import LuigiTask, TaskConfig

_METADATA_FIELDS = frozenset({"config"})

_ISO_DURATION_RE = re.compile(
    r"^(?P<sign>[+-])?P"
    r"(?:(?P<weeks>\d+(?:\.\d+)?)W)?"
    r"(?:(?P<days>\d+(?:\.\d+)?)D)?"
    r"(?:T"
    r"(?:(?P<hours>\d+(?:\.\d+)?)H)?"
    r"(?:(?P<minutes>\d+(?:\.\d+)?)M)?"
    r"(?:(?P<seconds>\d+(?:\.\d+)?)S)?"
    r")?$"
)


def _is_pydantic_instance(value: Any) -> bool:
    return not isinstance(value, type) and callable(getattr(value, "model_dump", None))


def _is_pydantic_class(cls: Any) -> bool:
    return isinstance(cls, type) and callable(getattr(cls, "model_validate", None))


def _encode_mapping_key(key: Any) -> str:
    encoded = encode_param(key)
    if isinstance(encoded, str):
        return encoded
    return str(encoded)


def encode_param(value: Any) -> Any:
    """Encode a Python task parameter value into a canonical JSON-safe value."""
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Enum):
        return encode_param(value.value)
    if isinstance(value, (int, float, str)):
        return value
    if isinstance(value, datetime):
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, time):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, PurePath):
        return str(value)
    if isinstance(value, UUID):
        return str(value)
    if isinstance(value, Decimal):
        return str(value)
    if _is_pydantic_instance(value):
        return value.model_dump(mode="json")
    if is_dataclass(value) and not isinstance(value, type):
        return {
            f.name: encode_param(getattr(value, f.name))
            for f in fields(value)
            if f.init
        }
    if isinstance(value, (list, tuple)):
        return [encode_param(item) for item in value]
    if isinstance(value, (set, frozenset)):
        encoded_items = [encode_param(item) for item in value]
        return sorted(
            encoded_items,
            key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":")),
        )
    if isinstance(value, Mapping):
        return {_encode_mapping_key(k): encode_param(v) for k, v in value.items()}

    raise TypeError(
        f"Task parameter value of type {type(value).__name__!r} is not serializable"
    )


def _parse_timedelta(value: Any) -> timedelta:
    if isinstance(value, timedelta):
        return value
    if isinstance(value, bool):
        raise ValueError(f"Expected timedelta, got bool {value!r}")
    if isinstance(value, (int, float)):
        return timedelta(seconds=value)
    if isinstance(value, str):
        raw = value.strip()
        try:
            return timedelta(seconds=float(raw))
        except ValueError:
            pass
        match = _ISO_DURATION_RE.match(raw)
        if match and any(
            match.group(part) is not None
            for part in ("weeks", "days", "hours", "minutes", "seconds")
        ):
            sign = -1.0 if match.group("sign") == "-" else 1.0
            delta = timedelta(
                weeks=float(match.group("weeks") or 0),
                days=float(match.group("days") or 0),
                hours=float(match.group("hours") or 0),
                minutes=float(match.group("minutes") or 0),
                seconds=float(match.group("seconds") or 0),
            )
            return delta * sign
    raise ValueError(
        f"Expected timedelta (seconds or ISO-8601 duration like 'PT1H30M'), got {value!r}"
    )


def _is_rich_string_type(annotation: Any) -> bool:
    """Return True if ``annotation`` decodes structured types from JSON strings."""
    if get_origin(annotation) is Annotated:
        return _is_rich_string_type(get_args(annotation)[0])
    if annotation in (date, datetime, time, timedelta, UUID, Decimal):
        return True
    return isinstance(annotation, type) and issubclass(annotation, (PurePath, Enum))


def _matches_json_primitive(value: Any, annotation: Any) -> bool:
    if annotation is bool:
        return isinstance(value, bool)
    if annotation is int:
        return isinstance(value, int) and not isinstance(value, bool)
    if annotation is float:
        return isinstance(value, float)
    if annotation is str:
        return isinstance(value, str)
    return False


def _decode_union(value: Any, args: tuple[Any, ...], annotation: Any) -> Any:
    if value is None:
        if type(None) in args:
            return None
        raise ValueError(f"None is not valid for {annotation}")

    non_none = [a for a in args if a is not type(None)]
    if len(non_none) == 1:
        return decode_param(value, non_none[0])

    # If the incoming value is already an exact instance of a non-str primitive
    # branch (e.g. int/float/bool), prefer that exact branch first.
    if isinstance(value, (bool, int, float)):
        for branch in non_none:
            if _matches_json_primitive(value, branch):
                return value

    # If the incoming value is a string and no rich string-decoded type competes
    # with `str` (e.g. `int | str`), keep exact `str` without coercing `"42"`.
    if (
        isinstance(value, str)
        and str in non_none
        and not any(_is_rich_string_type(branch) for branch in non_none)
    ):
        return value

    # Otherwise try non-str branches first so `date | str` decodes ISO dates
    # into `date` and falls back to `str` for plain strings.
    ordered = [b for b in non_none if b is not str] + [b for b in non_none if b is str]
    errors: list[str] = []
    for branch in ordered:
        try:
            return decode_param(value, branch)
        except (TypeError, ValueError) as err:
            errors.append(str(err))

    raise ValueError(
        f"Value {value!r} does not match {annotation} ({'; '.join(errors)})"
    )


def _safe_type_hints(obj: Any) -> dict[str, Any]:
    try:
        return get_type_hints(obj)
    except Exception:
        return {}


def decode_param(value: Any, annotation: Any) -> Any:
    """Decode a JSON-safe parameter value according to ``annotation``."""
    if (
        annotation is Any
        or annotation is inspect.Parameter.empty
        or annotation is object
    ):
        return value

    origin = get_origin(annotation)

    if origin is Annotated:
        return decode_param(value, get_args(annotation)[0])

    if origin in (Union, UnionType):
        return _decode_union(value, get_args(annotation), annotation)

    if annotation is type(None):
        if value is None:
            return None
        raise ValueError(f"Expected None, got {value!r}")

    if value is None:
        raise ValueError(f"Expected {annotation}, got None")

    if origin is Literal:
        allowed = get_args(annotation)
        for opt in allowed:
            if type(value) is type(opt) and value == opt:
                return opt
        for opt in allowed:
            if isinstance(opt, Enum):
                try:
                    decoded_enum = decode_param(value, type(opt))
                except ValueError:
                    continue
                if decoded_enum == opt:
                    return opt
        raise ValueError(f"Expected one of {allowed!r}, got {value!r}")

    if annotation is bool:
        if isinstance(value, bool):
            return value
        if isinstance(value, str):
            lower = value.strip().lower()
            if lower == "true":
                return True
            if lower == "false":
                return False
        raise ValueError(f"Expected bool, got {value!r}")

    if annotation is int:
        if isinstance(value, bool):
            raise ValueError(f"Expected int, got bool {value!r}")
        if isinstance(value, int):
            return value
        if isinstance(value, str):
            try:
                return int(value)
            except ValueError as err:
                raise ValueError(f"Expected int, got {value!r}") from err
        raise ValueError(f"Expected int, got {value!r}")

    if annotation is float:
        if isinstance(value, bool):
            raise ValueError(f"Expected float, got bool {value!r}")
        if isinstance(value, (int, float)):
            return float(value)
        if isinstance(value, str):
            try:
                return float(value)
            except ValueError as err:
                raise ValueError(f"Expected float, got {value!r}") from err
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

    if annotation is time:
        if isinstance(value, time):
            return value
        if isinstance(value, str):
            return time.fromisoformat(value)
        raise ValueError(f"Expected ISO-8601 time string, got {value!r}")

    if annotation is timedelta:
        return _parse_timedelta(value)

    if isinstance(annotation, type) and issubclass(annotation, PurePath):
        if isinstance(value, annotation):
            return value
        if isinstance(value, (str, PurePath)):
            return annotation(value)
        raise ValueError(f"Expected path string, got {value!r}")

    if annotation is UUID:
        if isinstance(value, UUID):
            return value
        if isinstance(value, str):
            return UUID(value)
        raise ValueError(f"Expected UUID string, got {value!r}")

    if annotation is Decimal:
        if isinstance(value, Decimal):
            return value
        if isinstance(value, bool):
            raise ValueError(f"Expected Decimal, got bool {value!r}")
        if isinstance(value, float):
            return Decimal(str(value))
        if isinstance(value, (str, int)):
            try:
                return Decimal(value)
            except InvalidOperation as err:
                raise ValueError(f"Expected Decimal, got {value!r}") from err
        raise ValueError(f"Expected Decimal, got {value!r}")

    if isinstance(annotation, type) and issubclass(annotation, Enum):
        if isinstance(value, annotation):
            return value
        try:
            return annotation(value)
        except ValueError:
            if isinstance(value, str) and value in annotation.__members__:
                return annotation[value]
        valid = [m.value for m in annotation]
        raise ValueError(
            f"Invalid value {value!r} for {annotation.__name__}; expected one of {valid!r}"
        )

    if _is_pydantic_class(annotation):
        if isinstance(value, annotation):
            return value
        return annotation.model_validate(value)

    if isinstance(annotation, type) and is_dataclass(annotation):
        if isinstance(value, annotation):
            return value
        if not isinstance(value, Mapping):
            raise ValueError(
                f"Expected object/dict for {annotation.__name__}, got {type(value).__name__}"
            )
        hints = _safe_type_hints(annotation)
        decoded_fields: dict[str, Any] = {}
        for k, v in value.items():
            field_ann = hints.get(k, Any)
            decoded_fields[k] = decode_param(v, field_ann)
        return annotation(**decoded_fields)

    if origin in (list, Sequence, MutableSequence):
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected list, got {type(value).__name__}")
        args = get_args(annotation)
        if args:
            return [decode_param(item, args[0]) for item in value]
        return list(value)

    if origin is tuple:
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected list/tuple, got {type(value).__name__}")
        args = get_args(annotation)
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(decode_param(item, args[0]) for item in value)
        if args:
            if len(value) != len(args):
                raise ValueError(
                    f"Expected tuple of length {len(args)}, got length {len(value)}"
                )
            return tuple(
                decode_param(item, elem_ann)
                for item, elem_ann in zip(value, args, strict=True)
            )
        return tuple(value)

    if origin in (set, frozenset, AbstractSet, MutableSet):
        if not isinstance(value, (list, tuple, set, frozenset)):
            raise ValueError(f"Expected list/set, got {type(value).__name__}")
        args = get_args(annotation)
        items = [decode_param(item, args[0]) for item in value] if args else list(value)
        if origin in (frozenset, AbstractSet):
            return frozenset(items)
        return set(items)

    if origin in (dict, Mapping, MutableMapping):
        if not isinstance(value, Mapping):
            raise ValueError(f"Expected dict, got {type(value).__name__}")
        args = get_args(annotation)
        if len(args) == 2:
            return {
                decode_param(k, args[0]): decode_param(v, args[1])
                for k, v in value.items()
            }
        return dict(value)

    if annotation is list:
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected list, got {type(value).__name__}")
        return list(value)

    if annotation is tuple:
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected tuple/list, got {type(value).__name__}")
        return tuple(value)

    if annotation is set:
        if not isinstance(value, (list, tuple, set, frozenset)):
            raise ValueError(f"Expected set/list, got {type(value).__name__}")
        return set(value)

    if annotation is frozenset:
        if not isinstance(value, (list, tuple, set, frozenset)):
            raise ValueError(f"Expected frozenset/list, got {type(value).__name__}")
        return frozenset(value)

    if annotation is dict:
        if not isinstance(value, Mapping):
            raise ValueError(f"Expected dict, got {type(value).__name__}")
        return dict(value)

    return value


def get_task_field_hints(task_cls: type[Any]) -> dict[str, Any]:
    """Return resolved type annotations for a :class:`LuigiTask` subclass."""
    if is_dataclass(task_cls):
        return _safe_type_hints(task_cls)
    init_fn = getattr(task_cls, "__init__", None)
    if init_fn is not None and init_fn is not object.__init__:
        hints = _safe_type_hints(init_fn)
        hints.pop("return", None)
        return hints
    return _safe_type_hints(task_cls)


def copy_task_config(cfg: TaskConfig) -> TaskConfig:
    """Return a clean defensive copy of a :class:`TaskConfig`."""
    return TaskConfig(
        task_queue=cfg.task_queue,
        resources=dict(cfg.resources),
        version=cfg.version,
        max_attempts=cfg.max_attempts,
        timeout_seconds=cfg.timeout_seconds,
        heartbeat_timeout_seconds=cfg.heartbeat_timeout_seconds,
        retry_initial_interval_seconds=cfg.retry_initial_interval_seconds,
        retry_backoff_coefficient=cfg.retry_backoff_coefficient,
    )


def instantiate_task_class(
    task_cls: type[Any],
    raw_params: Mapping[str, Any],
    *,
    config: TaskConfig | None = None,
) -> LuigiTask:
    """Instantiate ``task_cls`` from JSON-safe ``raw_params`` with type decoding.

    Supports frozen ``@dataclass`` tasks, plain ``LuigiTask`` subclasses with
    typed ``__init__`` methods, and duck-typed Pydantic v2 ``BaseModel`` tasks.
    """
    if not isinstance(task_cls, type) or not issubclass(task_cls, LuigiTask):
        mod_name = getattr(task_cls, "__module__", "")
        cls_name = getattr(task_cls, "__name__", repr(task_cls))
        raise TypeError(f"{mod_name}.{cls_name} is not a LuigiTask subclass")

    if _is_pydantic_class(task_cls):
        cls_any: Any = task_cls
        payload: dict[str, Any] = dict(raw_params)
        model_fields = getattr(cls_any, "model_fields", {})
        if config is not None and "config" in model_fields:
            payload["config"] = copy_task_config(config)
        validated = cls_any.model_validate(payload)
        if not isinstance(validated, LuigiTask):  # pragma: no cover
            raise TypeError(
                f"{task_cls.__module__}.{task_cls.__name__} is not a LuigiTask subclass"
            )
        return validated

    hints = get_task_field_hints(task_cls)
    kwargs: dict[str, Any] = {}
    for key, val in raw_params.items():
        if key in _METADATA_FIELDS:
            continue
        ann = hints.get(key, Any)
        try:
            kwargs[key] = decode_param(val, ann)
        except (TypeError, ValueError) as err:
            raise ValueError(f"Invalid value for parameter {key!r}: {err}") from err

    cls_obj: Any = task_cls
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
