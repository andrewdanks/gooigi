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
    GOOIGI_TASK_FAMILY_ATTR,
    connect_client,
    create_worker,
    deterministic_workflow_id,
    ensure_resource_manager,
    extract_summary_from_error,
    run_backfill,
    run_task,
    schedule_task,
    start_dag_workflow,
)
from gooigi.workflow import DAGRunInput, DAGWorkflow

try:
    __version__ = version("gooigi")
except PackageNotFoundError:  # pragma: no cover
    __version__ = "0.0.0"

__all__ = [
    "DEFAULT_RESOURCE_MANAGER_ID",
    "GOOIGI_TASK_FAMILY_ATTR",
    "DAGEdge",
    "DAGRunInput",
    "DAGSnapshot",
    "DAGWorkflow",
    "ExecutionSummary",
    "ExternalTask",
    "FsspecTarget",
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
    "start_dag_workflow",
]
