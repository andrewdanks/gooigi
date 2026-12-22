"""Task class introspection for the Gooigi Web UI trigger form."""

from __future__ import annotations

from collections.abc import Sequence
import contextlib
from dataclasses import MISSING, fields, is_dataclass
from datetime import date, datetime, timedelta
from decimal import Decimal
from enum import Enum
import importlib
import inspect
import logging
import os
from pathlib import PurePath
import re
import sys
from types import UnionType
from typing import Any, Literal, Union, get_args, get_origin, get_type_hints
import uuid

from gooigi.codec import (
    encode_default_value,
    encode_param,
    is_module_allowed,
)
from gooigi.codec import (
    parse_task_spec_str as _parse_task_spec_str,
)
from gooigi.task import Task, TaskConfig

_logger = logging.getLogger(__name__)
_CWD_ADDED = False
_OPTIONAL_RE = re.compile(r"^(?:typing\.)?Optional\[(.+)\]$")


def cwd_import_disabled() -> bool:
    """Return ``True`` if appending the working directory to ``sys.path`` is disabled."""
    return os.environ.get("GOOIGI_NO_CWD_IMPORT", "").strip().lower() in (
        "1",
        "true",
        "yes",
    )


def ensure_cwd_on_path(*, allow_cwd_import: bool = True) -> None:
    """Ensure the current working directory is appended to ``sys.path`` (at most once)."""
    global _CWD_ADDED
    if _CWD_ADDED or not allow_cwd_import or cwd_import_disabled():
        return
    cwd = os.getcwd()
    if cwd not in sys.path:
        sys.path.append(cwd)
    _CWD_ADDED = True


def _split_top_level_union(norm: str) -> list[str]:
    """Split a stringified PEP 604 union (e.g. ``list[str] | None``) at depth 0."""
    parts: list[str] = []
    depth = 0
    buf: list[str] = []
    for ch in norm:
        if ch in "([{":
            depth += 1
        elif ch in ")]}":
            depth = max(0, depth - 1)
        elif ch == "|" and depth == 0:
            parts.append("".join(buf).strip())
            buf = []
            continue
        buf.append(ch)
    parts.append("".join(buf).strip())
    return [p for p in parts if p]


def _classify_type(annotation: Any) -> tuple[str, str, bool, list[Any] | None]:
    """Return ``(input_kind, type_label, nullable, choices)`` for a type annotation."""
    if annotation is inspect.Parameter.empty or annotation is None:
        return "str", "Any", False, None

    if isinstance(annotation, str):
        norm = annotation.strip()
        opt_match = _OPTIONAL_RE.match(norm)
        if opt_match:
            inner = opt_match.group(1).strip()
            kind, _, _, choices = _classify_type(inner)
            return kind, norm, True, choices

        union_parts = _split_top_level_union(norm)
        if len(union_parts) > 1:
            nullable = any(p == "None" for p in union_parts)
            non_none = [p for p in union_parts if p != "None"]
            if len(non_none) == 1:
                kind, _, _, choices = _classify_type(non_none[0])
                return kind, norm, nullable, choices
            return "json", norm, nullable, None

        if norm == "bool":
            return "bool", norm, False, None
        if norm == "int":
            return "int", norm, False, None
        if norm == "float":
            return "float", norm, False, None
        if norm == "str":
            return "str", norm, False, None
        if norm in ("date", "datetime.date"):
            return "date", norm, False, None
        if norm in ("datetime", "datetime.datetime"):
            return "datetime", norm, False, None
        if norm in ("timedelta", "datetime.timedelta"):
            return "timedelta", norm, False, None
        if norm in (
            "Path",
            "PurePath",
            "UUID",
            "uuid.UUID",
            "Decimal",
            "decimal.Decimal",
        ):
            return "str", norm, False, None
        return "json", norm, False, None

    origin = get_origin(annotation)
    if origin is Literal:
        lit_args = get_args(annotation)
        nullable = any(a is None for a in lit_args)
        lit_choices = [encode_param(a) for a in lit_args if a is not None]
        label = f"Literal[{', '.join(repr(a) for a in lit_args)}]"
        return "enum", label, nullable, lit_choices
    if origin in (Union, UnionType):
        union_args = [a for a in get_args(annotation) if a is not type(None)]
        nullable = len(union_args) < len(get_args(annotation))
        if len(union_args) == 1:
            kind, inner_label, _, inner_choices = _classify_type(union_args[0])
            label = f"{inner_label} | None" if nullable else inner_label
            return kind, label, nullable, inner_choices
        return "json", str(annotation), nullable, None

    if annotation is bool:
        return "bool", "bool", False, None
    if annotation is int:
        return "int", "int", False, None
    if annotation is float:
        return "float", "float", False, None
    if annotation is str:
        return "str", "str", False, None
    if annotation is datetime:
        return "datetime", "datetime", False, None
    if annotation is date:
        return "date", "date", False, None
    if annotation is timedelta:
        return "timedelta", "timedelta", False, None
    if annotation is uuid.UUID:
        return "str", "UUID", False, None
    if annotation is Decimal:
        return "str", "Decimal", False, None
    if isinstance(annotation, type) and issubclass(annotation, Enum):
        choices = [encode_param(member.value) for member in annotation]
        return "enum", annotation.__name__, False, choices
    if isinstance(annotation, type) and issubclass(annotation, PurePath):
        return "str", annotation.__name__, False, None

    type_name = getattr(annotation, "__name__", None) or str(annotation)
    return "json", type_name, False, None


def _extract_default_task_config(task_cls: type[Task]) -> dict[str, Any]:
    cfg: TaskConfig | None = None
    cls_obj: Any = task_cls
    if is_dataclass(cls_obj):
        for f in fields(cls_obj):
            if f.name == "config":
                if f.default is not MISSING and isinstance(f.default, TaskConfig):
                    cfg = f.default
                elif f.default_factory is not MISSING:
                    try:
                        candidate = f.default_factory()
                        if isinstance(candidate, TaskConfig):
                            cfg = candidate
                    except Exception:
                        pass
                break
    if cfg is None:
        raw_cfg = getattr(task_cls, "config", None)
        if isinstance(raw_cfg, TaskConfig):
            cfg = raw_cfg
    if cfg is None:
        cfg = TaskConfig()
    return {
        "task_queue": cfg.task_queue,
        "resources": dict(cfg.resources),
        "max_attempts": cfg.max_attempts,
        "timeout_seconds": cfg.timeout_seconds,
        "heartbeat_timeout_seconds": cfg.heartbeat_timeout_seconds,
    }


def inspect_task_spec(
    spec_str: str, *, allowed_modules: Sequence[str] | None = None
) -> dict[str, Any]:
    """Introspect a ``module.path:ClassName`` task to extract dataclass/init fields.

    If the module cannot be imported in the UI server environment (e.g. tasks
    only live on remote workers), returns ``importable=False`` cleanly so the UI
    can fall back to manual JSON parameter entry.
    """
    module_name, class_name = _parse_task_spec_str(spec_str)
    if not is_module_allowed(module_name, allowed_modules):
        raise PermissionError(
            f"Module {module_name!r} is not permitted by allowed_modules."
        )
    ensure_cwd_on_path()

    try:
        mod = importlib.import_module(module_name)
        task_cls = getattr(mod, class_name)
    except (ImportError, AttributeError) as err:
        return {
            "spec": f"{module_name}:{class_name}",
            "module": module_name,
            "class_name": class_name,
            "importable": False,
            "reason": type(err).__name__,
            "doc": None,
            "fields": [],
            "default_config": None,
        }
    except Exception as err:
        _logger.warning("Error importing task %s:%s: %s", module_name, class_name, err)
        return {
            "spec": f"{module_name}:{class_name}",
            "module": module_name,
            "class_name": class_name,
            "importable": False,
            "reason": f"{type(err).__name__} during module import",
            "doc": None,
            "fields": [],
            "default_config": None,
        }

    if not isinstance(task_cls, type) or not issubclass(task_cls, Task):
        raise ValueError(f"{module_name}.{class_name} is not a Task subclass.")

    try:
        type_hints = get_type_hints(task_cls)
    except Exception:
        type_hints = {}

    extracted_fields: list[dict[str, Any]] = []
    cls_obj: Any = task_cls

    def _append_field(
        name: str,
        ann: Any,
        *,
        required: bool,
        has_default: bool,
        default_val: Any,
    ) -> None:
        input_kind, type_label, nullable, choices = _classify_type(ann)
        entry: dict[str, Any] = {
            "name": name,
            "input_type": input_kind,
            "type_label": type_label,
            "nullable": nullable,
            "required": required,
            "has_default": has_default,
            "default": default_val,
        }
        if choices is not None:
            entry["choices"] = choices
        extracted_fields.append(entry)

    if is_dataclass(cls_obj):
        for f in fields(cls_obj):
            if f.name == "config" or not f.init:
                continue
            ann = type_hints.get(f.name, f.type)
            has_default = False
            default_val: Any = None
            has_declared_default = (
                f.default is not MISSING or f.default_factory is not MISSING
            )
            if f.default is not MISSING:
                has_default, default_val = encode_default_value(f.default)
            elif f.default_factory is not MISSING:
                with contextlib.suppress(Exception):
                    has_default, default_val = encode_default_value(f.default_factory())
            _append_field(
                f.name,
                ann,
                required=not has_declared_default,
                has_default=has_default,
                default_val=default_val,
            )
    else:
        init_hints: dict[str, Any] = {}
        try:
            init_hints = get_type_hints(task_cls.__init__)
        except Exception:
            init_hints = {}
        sig = inspect.signature(task_cls.__init__)
        for param_name, param in sig.parameters.items():
            if param_name in ("self", "config"):
                continue
            if param.kind in (
                inspect.Parameter.VAR_POSITIONAL,
                inspect.Parameter.VAR_KEYWORD,
            ):
                continue
            ann = init_hints.get(param_name, param.annotation)
            has_default, default_val = encode_default_value(param.default)
            _append_field(
                param_name,
                ann,
                required=param.default is inspect.Parameter.empty,
                has_default=has_default,
                default_val=default_val,
            )

    doc = inspect.getdoc(task_cls)
    return {
        "spec": f"{module_name}:{class_name}",
        "module": module_name,
        "class_name": class_name,
        "importable": True,
        "reason": None,
        "doc": doc,
        "fields": extracted_fields,
        "default_config": _extract_default_task_config(task_cls),
    }
