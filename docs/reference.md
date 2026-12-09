# API Reference

## Tasks & Targets

::: temporal_luigi.task
    options:
      members:
        - Target
        - LocalTarget
        - LuigiTask

## Wire Format (`TaskSpec`)

::: temporal_luigi.spec
    options:
      members:
        - TaskSpec

## Execution Models & Summary Formatting

::: temporal_luigi.models
    options:
      members:
        - TaskStatus
        - TaskOutcome
        - TaskNodeSnapshot
        - DAGEdge
        - DAGSnapshot
        - ExecutionSummary
        - format_execution_summary

## Workflows

::: temporal_luigi.workflow
    options:
      members:
        - DAGRunInput
        - LuigiDAGWorkflow

## Global Resource Manager

::: temporal_luigi.resources
    options:
      members:
        - ResourceState
        - ResourceManagerWorkflow

## Activities

::: temporal_luigi.activities
    options:
      members:
        - LuigiActivities

## Worker & Client Helpers

::: temporal_luigi.worker
    options:
      members:
        - create_worker
        - ensure_resource_manager
        - run_task
        - extract_summary_from_error
