"""Slim zero-dependency stdlib parameter codec for :class:`Task` fields.

Converts core Python types (primitives, ``date``, ``datetime``, ``timedelta``,
``Path``, ``Enum``, ``T | None``, ``list``, ``tuple``, ``dict``, and nested
``@dataclass``) to and from canonical JSON-safe primitives for ``TaskSpec``,
deterministic ``task_id()`` hashing, CLI flags, and Web UI forms.
"""

from __future__ import annotations

from collections.abc import Mapping, Sequence
import contextlib
from dataclasses import MISSING, fields, is_dataclass
from datetime import UTC, date, datetime, timedelta
from decimal import Decimal, InvalidOperation
from enum import Enum
import inspect
import json
import logging
import math
import os
from pathlib import PurePath
import sys
from types import UnionType
from typing import (
    Annotated,
    Any,
    Literal,
    TypeAliasType,
    Union,
    get_args,
    get_origin,
    get_type_hints,
)
from uuid import UUID

from gooigi.task import Task, TaskConfig

_METADATA_FIELDS = frozenset({"config", "_fingerprint_cache"})
_logger = logging.getLogger(__name__)


def cwd_import_disabled() -> bool:
    """Return ``True`` if appending the working directory to ``sys.path`` is disabled."""
    return os.environ.get("GOOIGI_NO_CWD_IMPORT", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )


def ensure_cwd_on_path(*, allow_cwd_import: bool = True) -> None:
    """Ensure the current working directory is appended to ``sys.path``."""
    if not allow_cwd_import or cwd_import_disabled():
        return
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.append(cwd)


def parse_task_spec_str(spec_str: str) -> tuple[str, str]:
    """Validate and split a `module.path:ClassName` task specifier.

    Args:
        spec_str: Specifier string in `module.path:ClassName` format.

    Returns:
        A `(module_name, class_name)` tuple.

    Raises:
        ValueError: If `spec_str` is missing `:` or has an empty module/class name.
    """
    cleaned = spec_str.strip()
    if ":" not in cleaned:
        raise ValueError(
            f"Invalid task specifier {spec_str!r}. Expected 'module.path:ClassName'."
        )
    module_name, class_name = cleaned.split(":", 1)
    module_name = module_name.strip()
    class_name = class_name.strip()
    if not module_name or not class_name:
        raise ValueError(
            f"Invalid task specifier {spec_str!r}. Expected 'module.path:ClassName'."
        )
    return module_name, class_name


def is_module_allowed(module_name: str, allowed_modules: Sequence[str] | None) -> bool:
    """Return ``True`` if ``module_name`` is permitted under ``allowed_modules``.

    When ``allowed_modules`` is ``None``, all modules are permitted (local dev
    default). Otherwise ``module_name`` must equal or be a submodule of at
    least one allowed prefix (e.g. ``"my_pipelines"`` allows
    ``"my_pipelines.daily"``).
    """
    if allowed_modules is None:
        return True
    for prefix in allowed_modules:
        clean = prefix.strip().rstrip(".")
        if not clean:
            continue
        if module_name == clean or module_name.startswith(f"{clean}."):
            return True
    return False


def unwrap_annotation(annotation: Any) -> Any:
    """Unwrap Python 3.12 `TypeAliasType` (`type X = ...`) and `Annotated[T, ...]`."""
    seen: set[int] = set()
    cur = annotation
    while id(cur) not in seen:
        seen.add(id(cur))
        if isinstance(cur, TypeAliasType):
            cur = cur.__value__
            continue
        if get_origin(cur) is Annotated:
            args = get_args(cur)
            if args:
                cur = args[0]
                continue
        break
    return cur


def _annotation_expects_float(annotation: Any) -> bool:
    annotation = unwrap_annotation(annotation)
    if annotation is float:
        return True
    origin = get_origin(annotation)
    if origin in (Union, UnionType):
        return any(unwrap_annotation(a) is float for a in get_args(annotation))
    return False


def encode_param(value: Any, annotation: Any = Any) -> Any:
    """Encode a task parameter value into a canonical JSON-safe primitive."""
    annotation = unwrap_annotation(annotation)
    if value is None or isinstance(value, bool):
        return value
    if isinstance(value, Enum):
        return encode_param(value.value)
    if isinstance(value, float) and not math.isfinite(value):
        raise ValueError(f"Non-finite float {value!r} is not JSON-serializable")
    if isinstance(value, int) and _annotation_expects_float(annotation):
        return float(value)
    if isinstance(value, (int, float, str)):
        return value
    if isinstance(value, datetime):
        if value.tzinfo is not None:
            return value.astimezone(UTC).isoformat()
        return value.isoformat()
    if isinstance(value, date):
        return value.isoformat()
    if isinstance(value, timedelta):
        return value.total_seconds()
    if isinstance(value, (UUID, Decimal)):
        return str(value)
    if isinstance(value, PurePath):
        return str(value)
    if is_dataclass(value) and not isinstance(value, type):
        hints = _safe_type_hints(type(value))
        return {
            f.name: encode_param(getattr(value, f.name), hints.get(f.name, Any))
            for f in fields(value)
            if f.init
        }
    if isinstance(value, (list, tuple)):
        origin = get_origin(annotation)
        args = get_args(annotation)
        if origin is tuple and args:
            if len(args) == 2 and args[1] is Ellipsis:
                return [encode_param(item, args[0]) for item in value]
            if len(args) == len(value):
                return [
                    encode_param(item, arg)
                    for item, arg in zip(value, args, strict=True)
                ]
        if origin in (list, Sequence) and args:
            return [encode_param(item, args[0]) for item in value]
        return [encode_param(item) for item in value]
    if isinstance(value, (set, frozenset)):
        origin = get_origin(annotation)
        args = get_args(annotation)
        elem_ann = args[0] if origin in (set, frozenset) and args else Any
        encoded_items = [encode_param(item, elem_ann) for item in value]
        return sorted(
            encoded_items,
            key=lambda item: json.dumps(item, sort_keys=True, separators=(",", ":")),
        )
    if isinstance(value, Mapping):
        origin = get_origin(annotation)
        args = get_args(annotation)
        val_ann = args[1] if origin in (dict, Mapping) and len(args) == 2 else Any
        return {
            str(encode_param(k)): encode_param(v, val_ann) for k, v in value.items()
        }
    raise TypeError(
        f"Task parameter value of type {type(value).__name__!r} is not serializable"
    )


def _safe_type_hints(obj: Any) -> dict[str, Any]:
    try:
        return get_type_hints(obj)
    except Exception as err:
        _logger.warning(
            "Failed to resolve type hints for %r (%s: %s); falling back to untyped parameter decoding. "
            "Ensure types used in Task fields are imported at runtime (not only under TYPE_CHECKING).",
            obj,
            type(err).__name__,
            err,
        )
        return {}


def decode_param(value: Any, annotation: Any, *, coerce_strings: bool = False) -> Any:
    """Decode a JSON-safe parameter value according to ``annotation``.

    When ``coerce_strings`` is ``False`` (the default for wire/JSON decoding),
    string values are not coerced into ``bool``, ``int``, or ``float`` so
    union annotations like ``int | str`` preserve string values faithfully.
    """
    annotation = unwrap_annotation(annotation)
    if annotation in (Any, inspect.Parameter.empty, object):
        return value

    origin = get_origin(annotation)
    if origin is Literal:
        allowed = get_args(annotation)
        for choice in allowed:
            if type(value) is type(choice) and value == choice:
                return choice
            if isinstance(choice, Enum) and (
                (type(value) is type(choice.value) and value == choice.value)
                or (isinstance(value, str) and value == choice.name)
            ):
                return choice
        if coerce_strings and isinstance(value, str):
            for choice in allowed:
                if isinstance(choice, bool):
                    if value.strip().lower() == str(choice).lower():
                        return choice
                elif isinstance(choice, int) and not isinstance(choice, bool):
                    try:
                        if int(value) == choice:
                            return choice
                    except ValueError:
                        pass
                elif isinstance(choice, Enum):
                    try:
                        if (
                            decode_param(value, type(choice), coerce_strings=True)
                            == choice
                        ):
                            return choice
                    except ValueError:
                        pass
        allowed_str = ", ".join(repr(c) for c in allowed)
        raise ValueError(f"Expected one of ({allowed_str}), got {value!r}")

    if origin in (Union, UnionType):
        args = get_args(annotation)
        if value is None:
            if type(None) in args:
                return None
            raise ValueError(f"None is not valid for {annotation}")
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            return decode_param(value, non_none[0], coerce_strings=coerce_strings)
        for branch in non_none:
            try:
                return decode_param(value, branch, coerce_strings=False)
            except (TypeError, ValueError):
                continue
        if coerce_strings:
            for branch in non_none:
                try:
                    return decode_param(value, branch, coerce_strings=True)
                except (TypeError, ValueError):
                    continue
        raise ValueError(f"Value {value!r} does not match {annotation}")

    if value is None:
        raise ValueError(f"Expected {annotation}, got None")

    if annotation is bool:
        if isinstance(value, bool):
            return value
        if (
            coerce_strings
            and isinstance(value, str)
            and value.strip().lower() in ("true", "false")
        ):
            return value.strip().lower() == "true"
        raise ValueError(f"Expected bool, got {value!r}")

    if annotation is int:
        if isinstance(value, bool):
            raise ValueError(f"Expected int, got bool {value!r}")
        if isinstance(value, int):
            return value
        if coerce_strings and isinstance(value, str):
            return int(value)
        raise ValueError(f"Expected int, got {value!r}")

    if annotation is float:
        if isinstance(value, bool):
            raise ValueError(f"Expected float, got bool {value!r}")
        if isinstance(value, (int, float)):
            return float(value)
        if coerce_strings and isinstance(value, str):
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
        if not isinstance(value, bool) and (
            isinstance(value, (int, float))
            or (coerce_strings and isinstance(value, str))
        ):
            return timedelta(seconds=float(value))
        raise ValueError(f"Expected timedelta in seconds, got {value!r}")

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
        if isinstance(value, (int, float, str)):
            try:
                return Decimal(str(value))
            except InvalidOperation as err:
                raise ValueError(f"Expected Decimal, got {value!r}") from err
        raise ValueError(f"Expected Decimal, got {value!r}")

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
            if isinstance(value, str):
                if value in annotation.__members__:
                    return annotation[value]
                if coerce_strings:
                    try:
                        parsed_enum_val = json.loads(value)
                    except json.JSONDecodeError:
                        parsed_enum_val = None
                    if parsed_enum_val is not None:
                        try:
                            return annotation(parsed_enum_val)
                        except ValueError:
                            pass
        raise ValueError(f"Invalid value {value!r} for {annotation.__name__}")

    if isinstance(annotation, type) and is_dataclass(annotation):
        if isinstance(value, annotation):
            return value
        if not isinstance(value, Mapping):
            raise ValueError(f"Expected mapping for {annotation.__name__}")
        hints = _safe_type_hints(annotation)
        return annotation(
            **{
                k: decode_param(v, hints.get(k, Any), coerce_strings=coerce_strings)
                for k, v in value.items()
            }
        )

    if origin in (list, Sequence):
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected list, got {type(value).__name__}")
        args = get_args(annotation)
        return (
            [decode_param(v, args[0], coerce_strings=coerce_strings) for v in value]
            if args
            else list(value)
        )

    if origin is tuple:
        if not isinstance(value, (list, tuple)):
            raise ValueError(f"Expected tuple/list, got {type(value).__name__}")
        args = get_args(annotation)
        if len(args) == 2 and args[1] is Ellipsis:
            return tuple(
                decode_param(v, args[0], coerce_strings=coerce_strings) for v in value
            )
        if args:
            if len(value) != len(args):
                raise ValueError(
                    f"Expected tuple of length {len(args)}, got {len(value)}"
                )
            return tuple(
                decode_param(v, a, coerce_strings=coerce_strings)
                for v, a in zip(value, args, strict=True)
            )
        return tuple(value)

    if origin is frozenset:
        if not isinstance(value, (list, tuple, set, frozenset)):
            raise ValueError(
                f"Expected list/set for frozenset, got {type(value).__name__}"
            )
        args = get_args(annotation)
        return (
            frozenset(
                decode_param(v, args[0], coerce_strings=coerce_strings) for v in value
            )
            if args
            else frozenset(value)
        )

    if origin is set:
        if not isinstance(value, (list, tuple, set, frozenset)):
            raise ValueError(f"Expected list/set for set, got {type(value).__name__}")
        args = get_args(annotation)
        return (
            {decode_param(v, args[0], coerce_strings=coerce_strings) for v in value}
            if args
            else set(value)
        )

    if origin in (dict, Mapping):
        if not isinstance(value, Mapping):
            raise ValueError(f"Expected dict, got {type(value).__name__}")
        args = get_args(annotation)
        if len(args) == 2:
            return {
                decode_param(k, args[0], coerce_strings=True): decode_param(
                    v, args[1], coerce_strings=coerce_strings
                )
                for k, v in value.items()
            }
        return dict(value)

    return value


def parse_cli_param(raw_val: str, annotation: Any) -> Any:
    """Parse a raw CLI ``--param`` string using the target field's type annotation.

    Typed scalar fields (especially ``str``) win over eager JSON parsing so
    numeric strings like ``--param game_id=20260115`` stay strings. Structured
    fields (``list``, ``tuple``, ``set``, ``frozenset``, ``dict``, nested
    dataclasses) and ``bool`` accept JSON syntax.
    """
    annotation = unwrap_annotation(annotation)
    if annotation in (Any, inspect.Parameter.empty, object):
        try:
            return json.loads(raw_val)
        except json.JSONDecodeError:
            return raw_val

    origin = get_origin(annotation)
    if origin is Literal:
        args = get_args(annotation)
        if raw_val.strip().lower() == "null" and None in args:
            return None
        return raw_val

    if origin in (Union, UnionType):
        args = get_args(annotation)
        if raw_val.strip().lower() == "null" and type(None) in args:
            return None
        non_none = [a for a in args if a is not type(None)]
        if len(non_none) == 1:
            return parse_cli_param(raw_val, non_none[0])
        for branch in non_none:
            try:
                parsed = parse_cli_param(raw_val, branch)
                return decode_param(parsed, branch, coerce_strings=True)
            except (TypeError, ValueError):
                continue
        try:
            return json.loads(raw_val)
        except json.JSONDecodeError:
            return raw_val

    if annotation is str:
        return raw_val

    if annotation is bool:
        lower = raw_val.strip().lower()
        if lower in ("true", "false"):
            return lower == "true"
        try:
            parsed = json.loads(raw_val)
        except json.JSONDecodeError as err:
            raise ValueError(f"Expected bool, got {raw_val!r}") from err
        return parsed

    if annotation in (int, float, date, datetime, timedelta, UUID, Decimal) or (
        isinstance(annotation, type) and issubclass(annotation, PurePath)
    ):
        return raw_val

    if isinstance(annotation, type) and issubclass(annotation, Enum):
        try:
            return decode_param(raw_val, annotation, coerce_strings=True)
        except ValueError:
            try:
                return json.loads(raw_val)
            except json.JSONDecodeError:
                return raw_val

    if origin in (list, Sequence, tuple, set, frozenset, dict, Mapping) or (
        isinstance(annotation, type) and is_dataclass(annotation)
    ):
        try:
            return json.loads(raw_val)
        except json.JSONDecodeError as err:
            raise ValueError(
                f"Expected JSON value for {annotation}, got {raw_val!r}"
            ) from err

    try:
        return json.loads(raw_val)
    except json.JSONDecodeError:
        return raw_val


def instantiate_task_from_cli_params(
    task_cls: type[Any],
    raw_params: Mapping[str, str],
) -> Task:
    """Instantiate ``task_cls`` from raw CLI ``KEY=VALUE`` strings using field annotations."""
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

    parsed: dict[str, Any] = {}
    for key, raw_val in raw_params.items():
        if key in _METADATA_FIELDS:
            continue
        try:
            parsed[key] = parse_cli_param(raw_val, hints.get(key, Any))
        except (TypeError, ValueError) as err:
            raise ValueError(f"Invalid value for parameter {key!r}: {err}") from err

    return instantiate_task_class(task_cls, parsed, coerce_strings=True)


def copy_task_config(cfg: TaskConfig) -> TaskConfig:
    """Return a defensive copy of a :class:`TaskConfig`."""
    return TaskConfig(
        task_queue=cfg.task_queue,
        resources=dict(cfg.resources),
        max_attempts=cfg.max_attempts,
        timeout_seconds=cfg.timeout_seconds,
        heartbeat_timeout_seconds=cfg.heartbeat_timeout_seconds,
        retry_initial_interval_seconds=cfg.retry_initial_interval_seconds,
        retry_backoff_coefficient=cfg.retry_backoff_coefficient,
        non_retryable_error_types=tuple(cfg.non_retryable_error_types),
        auto_heartbeat=cfg.auto_heartbeat,
        verify_complete=cfg.verify_complete,
    )


def instantiate_task_class(
    task_cls: type[Any],
    raw_params: Mapping[str, Any],
    *,
    config: TaskConfig | None = None,
    coerce_strings: bool = False,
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
            kwargs[key] = decode_param(
                val, hints.get(key, Any), coerce_strings=coerce_strings
            )
        except (TypeError, ValueError) as err:
            raise ValueError(f"Invalid value for parameter {key!r}: {err}") from err

    if config is not None and is_dataclass(cls_obj):
        init_field_names = {f.name for f in fields(cls_obj) if f.init}
        if "config" in init_field_names:
            kwargs["config"] = copy_task_config(config)

    instance: Task = task_cls(**kwargs)
    if config is not None and "config" not in kwargs:
        existing_cfg = getattr(instance, "config", None)
        if existing_cfg != config:
            with contextlib.suppress(AttributeError, TypeError):
                object.__setattr__(instance, "config", copy_task_config(config))
    return instance


_ALLOWED_CONFIG_OVERRIDE_KEYS = frozenset(
    {
        "task_queue",
        "resources",
        "max_attempts",
        "timeout_seconds",
        "heartbeat_timeout_seconds",
        "retry_initial_interval_seconds",
        "retry_backoff_coefficient",
        "non_retryable_error_types",
        "auto_heartbeat",
        "verify_complete",
    }
)


def apply_task_config_override(
    raw: Any, *, base: TaskConfig | None = None
) -> TaskConfig:
    """Validate and merge a partial JSON ``TaskConfig`` override onto ``base``."""
    defaults = base or TaskConfig()
    if not isinstance(raw, Mapping):
        return defaults

    unknown = sorted(str(k) for k in raw if k not in _ALLOWED_CONFIG_OVERRIDE_KEYS)
    if unknown:
        raise ValueError(f"Unknown TaskConfig override field(s): {', '.join(unknown)}")

    resources: dict[str, int] = dict(defaults.resources)
    if "resources" in raw:
        res_raw = raw["resources"]
        if not isinstance(res_raw, Mapping):
            raise ValueError("'resources' in config must be a JSON object")
        resources = {}
        for k, v in res_raw.items():
            if isinstance(v, bool) or not isinstance(v, int) or v < 0:
                raise ValueError(
                    f"Resource requirement for {k!r} must be a non-negative integer"
                )
            resources[str(k)] = v

    raw_max_attempts = raw.get("max_attempts", defaults.max_attempts)
    if raw_max_attempts is not None and (
        isinstance(raw_max_attempts, bool)
        or not isinstance(raw_max_attempts, int)
        or raw_max_attempts < 1
    ):
        raise ValueError("'max_attempts' in config must be a positive integer")

    raw_timeout = raw.get("timeout_seconds", defaults.timeout_seconds)
    if raw_timeout is not None and (
        isinstance(raw_timeout, bool)
        or not isinstance(raw_timeout, int)
        or raw_timeout < 1
    ):
        raise ValueError("'timeout_seconds' in config must be a positive integer")

    raw_hb = raw.get("heartbeat_timeout_seconds", defaults.heartbeat_timeout_seconds)
    if raw_hb is not None and (
        isinstance(raw_hb, bool) or not isinstance(raw_hb, int) or raw_hb < 1
    ):
        raise ValueError(
            "'heartbeat_timeout_seconds' in config must be a positive integer"
        )

    raw_retry_init = raw.get(
        "retry_initial_interval_seconds", defaults.retry_initial_interval_seconds
    )
    if (
        isinstance(raw_retry_init, bool)
        or not isinstance(raw_retry_init, (int, float))
        or raw_retry_init <= 0
    ):
        raise ValueError(
            "'retry_initial_interval_seconds' in config must be a positive number"
        )

    raw_backoff = raw.get(
        "retry_backoff_coefficient", defaults.retry_backoff_coefficient
    )
    if (
        isinstance(raw_backoff, bool)
        or not isinstance(raw_backoff, (int, float))
        or raw_backoff < 1.0
    ):
        raise ValueError(
            "'retry_backoff_coefficient' in config must be a number >= 1.0"
        )

    if "non_retryable_error_types" in raw:
        raw_nre = raw["non_retryable_error_types"]
        if (
            isinstance(raw_nre, (str, bytes))
            or not isinstance(raw_nre, Sequence)
            or not all(isinstance(x, str) and x.strip() for x in raw_nre)
        ):
            raise ValueError(
                "'non_retryable_error_types' in config must be a list of non-empty strings"
            )
        non_retryable: list[str] = [x.strip() for x in raw_nre]
    else:
        non_retryable = list(defaults.non_retryable_error_types)

    raw_auto_hb = raw.get("auto_heartbeat", defaults.auto_heartbeat)
    if not isinstance(raw_auto_hb, bool):
        raise ValueError("'auto_heartbeat' in config must be a boolean")

    raw_verify = raw.get("verify_complete", defaults.verify_complete)
    if not isinstance(raw_verify, bool):
        raise ValueError("'verify_complete' in config must be a boolean")

    if "task_queue" in raw:
        raw_queue = raw["task_queue"]
        if raw_queue is not None and not isinstance(raw_queue, str):
            raise ValueError("'task_queue' in config must be a string")
        resolved_queue = (
            raw_queue.strip() or None if isinstance(raw_queue, str) else None
        )
    else:
        resolved_queue = defaults.task_queue

    return TaskConfig(
        task_queue=resolved_queue,
        resources=resources,
        max_attempts=raw_max_attempts,
        timeout_seconds=raw_timeout,
        heartbeat_timeout_seconds=raw_hb,
        retry_initial_interval_seconds=float(raw_retry_init),
        retry_backoff_coefficient=float(raw_backoff),
        non_retryable_error_types=non_retryable,
        auto_heartbeat=raw_auto_hb,
        verify_complete=raw_verify,
    )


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
