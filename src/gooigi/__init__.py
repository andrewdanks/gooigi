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
    AsyncTaskRun,
    AsyncYields,
    DynamicDeps,
    ExternalTask,
    FsspecTarget,
    LocalTarget,
    Target,
    Task,
    TaskConfig,
    TaskContext,
    TaskRun,
    WrapperTask,
    Yields,
    param,
)
from gooigi.testing import arun_local, run_local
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
    "AsyncTaskRun",
    "AsyncYields",
    "BackfillStatus",
    "DynamicDeps",
    "ExecutionSummary",
    "ExternalTask",
    "FsspecTarget",
    "LocalTarget",
    "RunOptions",
    "Target",
    "Task",
    "TaskConfig",
    "TaskContext",
    "TaskOutcome",
    "TaskRun",
    "TaskStatus",
    "WrapperTask",
    "Yields",
    "__version__",
    "arun_local",
    "connect_client",
    "create_worker",
    "deterministic_workflow_id",
    "ensure_resource_manager",
    "extract_summary_from_error",
    "format_execution_summary",
    "param",
    "run_backfill",
    "run_local",
    "run_task",
    "schedule_task",
    "start_backfill_workflow",
]
