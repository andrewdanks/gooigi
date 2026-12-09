"""Temporal-Luigi: A durable execution re-implementation of Luigi backed by Temporal."""

from __future__ import annotations

from importlib.metadata import PackageNotFoundError, version

from temporal_luigi.activities import LuigiActivities
from temporal_luigi.models import (
    DAGEdge,
    DAGSnapshot,
    ExecutionSummary,
    TaskNodeSnapshot,
    TaskOutcome,
    TaskStatus,
    format_execution_summary,
)
from temporal_luigi.resources import (
    DEFAULT_RESOURCE_MANAGER_ID,
    ResourceManagerWorkflow,
    ResourceState,
)
from temporal_luigi.spec import TaskSpec
from temporal_luigi.task import LocalTarget, LuigiTask, Target, TaskConfig
from temporal_luigi.worker import (
    create_worker,
    ensure_resource_manager,
    extract_summary_from_error,
    run_task,
)
from temporal_luigi.workflow import DAGRunInput, LuigiDAGWorkflow

try:
    __version__ = version("temporal-luigi")
except PackageNotFoundError:  # pragma: no cover
    __version__ = "0.0.0"

__all__ = [
    "DEFAULT_RESOURCE_MANAGER_ID",
    "DAGEdge",
    "DAGRunInput",
    "DAGSnapshot",
    "ExecutionSummary",
    "LocalTarget",
    "LuigiActivities",
    "LuigiDAGWorkflow",
    "LuigiTask",
    "ResourceManagerWorkflow",
    "ResourceState",
    "Target",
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
