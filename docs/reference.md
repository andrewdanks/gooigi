# API Reference

Organized by developer workflow: start with **Pipeline Authoring** to write tasks and targets, move to **Running, Workers, Schedules & Backfills** to operate pipelines, use **Web UI Server** to embed or serve the dashboard, and consult **Advanced: Wire Format, Workflows & Activities** when integrating directly with Temporal.

## 1. Pipeline Authoring

Everything needed to define typed `@dataclass(frozen=True)` tasks, dependencies, configuration, and storage targets — with zero `temporalio` imports.

::: gooigi.task
    options:
      members:
        - Task
        - ExternalTask
        - WrapperTask
        - TaskConfig
        - TaskContext
        - param
        - Target
        - LocalTarget
        - FsspecTarget
        - DynamicDeps
        - TaskRun
        - AsyncTaskRun
        - Yields
        - AsyncYields

### In-Process Testing & Dry-Run Planning

Fast zero-Temporal execution and dry-run DAG planning helpers for unit tests, scripts, and notebooks.

::: gooigi.testing
    options:
      members:
        - run_local
        - arun_local

::: gooigi.plan
    options:
      members:
        - plan_task
        - aplan_task
        - DAGPlan
        - PlannedTask
        - PlanAction

## 2. Running, Workers, Schedules & Backfills

Client, worker, resource manager, schedule, backfill, and execution-summary APIs for running Gooigi pipelines programmatically.

### Execution & Operations Helpers

::: gooigi.worker
    options:
      members:
        - connect_client
        - create_worker
        - ensure_resource_manager
        - RunOptions
        - run_task
        - start_dag_workflow
        - schedule_task
        - run_backfill
        - start_backfill_workflow
        - extract_summary_from_error
        - deterministic_workflow_id
        - GOOIGI_TASK_FAMILY_ATTR

::: gooigi.resources
    options:
      members:
        - DEFAULT_RESOURCE_MANAGER_ID

### Execution Summaries & Statuses

::: gooigi.models
    options:
      members:
        - ExecutionSummary
        - TaskStatus
        - TaskOutcome
        - format_execution_summary

## 3. Web UI

Helpers for running the stateless Gooigi Web UI standalone or embedding its Starlette ASGI app inside an existing service.

::: gooigi.ui
    options:
      members:
        - create_ui_app
        - create_ui_app_from_config
        - run_ui_server
        - running_ui_server

## 4. Advanced: Wire Format, Workflows & Activities

Lower-level types used when inspecting Temporal histories, querying live workflows, or customizing workers and activities directly.

### Wire Format (`TaskSpec`)

::: gooigi.spec
    options:
      members:
        - TaskSpec

### Workflows

::: gooigi.workflow
    options:
      members:
        - DAGRunInput
        - DAGWorkflow

### Durable Backfills

::: gooigi.backfill
    options:
      members:
        - BackfillInput
        - BackfillStatus
        - BackfillWorkflow

### Global Resource Manager

::: gooigi.resources
    options:
      members:
        - ResourceState
        - ResourceManagerWorkflow

### Activities

::: gooigi.activities
    options:
      members:
        - GooigiActivities

### DAG Snapshots & Activity Results

::: gooigi.models
    options:
      members:
        - RunResult
        - DAGSnapshot
        - TaskNodeSnapshot
        - DAGEdge
