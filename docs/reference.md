# API Reference

## Tasks, Parameters & Targets

::: gooigi.task
    options:
      members:
        - Target
        - LocalTarget
        - FsspecTarget
        - Task
        - ExternalTask
        - WrapperTask
        - TaskConfig
        - param

## Wire Format (`TaskSpec`)

::: gooigi.spec
    options:
      members:
        - TaskSpec

## Execution Models & Summary Formatting

::: gooigi.models
    options:
      members:
        - TaskStatus
        - RunResult
        - TaskOutcome
        - TaskNodeSnapshot
        - DAGEdge
        - DAGSnapshot
        - ExecutionSummary
        - format_execution_summary

## Workflows

::: gooigi.workflow
    options:
      members:
        - DAGRunInput
        - DAGWorkflow

## Global Resource Manager

::: gooigi.resources
    options:
      members:
        - ResourceState
        - ResourceManagerWorkflow

## Activities

::: gooigi.activities
    options:
      members:
        - GooigiActivities

## Worker, Client, Schedule & Backfill Helpers

::: gooigi.worker
    options:
      members:
        - GOOIGI_TASK_FAMILY_ATTR
        - deterministic_workflow_id
        - connect_client
        - create_worker
        - ensure_resource_manager
        - run_task
        - schedule_task
        - run_backfill
        - extract_summary_from_error
