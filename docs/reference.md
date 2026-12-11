# API Reference

## Tasks & Targets

::: gooigi.task
    options:
      members:
        - Target
        - LocalTarget
        - Task
        - TaskConfig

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

## Worker & Client Helpers

::: gooigi.worker
    options:
      members:
        - create_worker
        - ensure_resource_manager
        - run_task
        - extract_summary_from_error
