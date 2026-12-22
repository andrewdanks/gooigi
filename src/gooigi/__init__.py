"""Gooigi: Target-driven Python data pipelines backed by Temporal."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from gooigi.backfill import BackfillStatus
from gooigi.models import (
    ExecutionSummary,
    TaskOutcome,
    TaskStatus,
    format_execution_summary,
)
from gooigi.resources import DEFAULT_RESOURCE_MANAGER_ID
from gooigi.task import (
    ExternalTask,
    FsspecTarget,
    LocalTarget,
    Target,
    Task,
    TaskConfig,
    WrapperTask,
    param,
)
from gooigi.worker import (
    RunOptions,
    connect_client,
    create_worker,
    deterministic_workflow_id,
    ensure_resource_manager,
    extract_summary_from_error,
    run_backfill,
    run_task,
    schedule_task,
    start_backfill_workflow,
)

try:
    __version__ = version("gooigi")
except PackageNotFoundError:  # pragma: no cover
    __version__ = "0.0.0"

__all__ = [
    "DEFAULT_RESOURCE_MANAGER_ID",
    "BackfillStatus",
    "ExecutionSummary",
    "ExternalTask",
    "FsspecTarget",
    "LocalTarget",
    "RunOptions",
    "Target",
    "Task",
    "TaskConfig",
    "TaskOutcome",
    "TaskStatus",
    "WrapperTask",
    "__version__",
    "connect_client",
    "create_worker",
    "deterministic_workflow_id",
    "ensure_resource_manager",
    "extract_summary_from_error",
    "format_execution_summary",
    "param",
    "run_backfill",
    "run_task",
    "schedule_task",
    "start_backfill_workflow",
]
