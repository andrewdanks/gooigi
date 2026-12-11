"""Gooigi: A modern Python re-implementation of Luigi backed by Temporal."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from gooigi.activities import GooigiActivities
from gooigi.models import (
    DAGEdge,
    DAGSnapshot,
    ExecutionSummary,
    RunResult,
    TaskNodeSnapshot,
    TaskOutcome,
    TaskStatus,
    format_execution_summary,
)
from gooigi.resources import (
    DEFAULT_RESOURCE_MANAGER_ID,
    ResourceManagerWorkflow,
    ResourceState,
)
from gooigi.spec import TaskSpec
from gooigi.task import LocalTarget, Target, Task, TaskConfig
from gooigi.worker import (
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    run_task,
)
from gooigi.workflow import DAGRunInput, DAGWorkflow

try:
    __version__ = version("gooigi")
except PackageNotFoundError:  # pragma: no cover
    __version__ = "0.0.0"

__all__ = [
    "DEFAULT_RESOURCE_MANAGER_ID",
    "DAGEdge",
    "DAGRunInput",
    "DAGSnapshot",
    "DAGWorkflow",
    "ExecutionSummary",
    "GooigiActivities",
    "LocalTarget",
    "ResourceManagerWorkflow",
    "ResourceState",
    "RunResult",
    "Target",
    "Task",
    "TaskConfig",
    "TaskNodeSnapshot",
    "TaskOutcome",
    "TaskSpec",
    "TaskStatus",
    "__version__",
    "create_worker",
    "ensure_resource_manager",
    "extract_summary_from_error",
    "format_execution_summary",
    "run_task",
]
