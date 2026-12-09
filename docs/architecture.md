# Architecture

Temporal-Luigi maps each classic Luigi concept onto an idiomatic Temporal durable execution primitive.

## Concept Mapping

| Luigi Concept | Temporal Primitive | Module |
|---|---|---|
| `LuigiTask` (`requires`/`output`/`run`) | Plain Python dataclass (zero `temporalio` imports) | `temporal_luigi.task` |
| Task identity & wire format | `TaskSpec` + deterministic SHA-256 `task_id()` | `temporal_luigi.spec` |
| User I/O & code execution | `LuigiActivities` (`luigi_is_complete`, `luigi_requires`, `luigi_run`) | `temporal_luigi.activities` |
| DAG interpreter & diamond dedup | `LuigiDAGWorkflow` (`_in_flight` deduplication + backward pruning) | `temporal_luigi.workflow` |
| Dynamic `yield` dependencies | `@workflow.update` (`add_dynamic_deps`) + cycle-detecting validator | `temporal_luigi.workflow` |
| Live progress & ASCII summary | `@workflow.query` (`get_summary`) + `format_execution_summary()` | `temporal_luigi.models` |
| Global `resources = {"db": 2}` | `ResourceManagerWorkflow` Entity Workflow + Continue-As-New | `temporal_luigi.resources` |
| Worker routing (`task_queue="gpu"`) | Activity `task_queue` routing across worker pools | `temporal_luigi.worker` |

## Execution Flow

```mermaid
flowchart TD
    Client["run_task(client, root)"] --> WF["LuigiDAGWorkflow"]
    WF --> Complete["Activity: luigi_is_complete"]
    Complete -->|True| Done["ALREADY_DONE (prune upstream)"]
    Complete -->|False| Requires["Activity: luigi_requires"]
    Requires --> FanOut["Deduplicated concurrent _ensure(dep)"]
    FanOut --> Acquire["Activity: acquire_resources (optional)"]
    Acquire --> RM["ResourceManagerWorkflow (Entity Workflow)"]
    Acquire --> Run["Activity: luigi_run"]
    Run -->|yield deps| Update["Update: add_dynamic_deps (cycle validator)"]
    Update --> WF
    Run -->|finally| Release["Signal: release(lease_id)"]
    Release --> RM
```

## Design Notes & Limitations

- **JSON-serializable parameters**: `TaskSpec` serializes dataclass fields to JSON to compute canonical SHA-256 `task_id()` hashes and cross the Workflow/Activity boundary. Keep task parameters JSON-serializable (`str`, `int`, `float`, `bool`, `list`, `dict`, `None`).
- **Idempotency**: `luigi_run` checks `task.complete()` before executing `task.run()`, protecting against duplicate work during retries or concurrent DAG runs. User `run()` implementations should still write outputs atomically where possible.
- **Failure semantics**: By default, `fail_workflow_on_task_error=True` causes `LuigiDAGWorkflow` to fail with a non-retryable `ApplicationError(type="LuigiDAGFailed")` containing both the formatted ASCII summary and the structured `ExecutionSummary` in `details[0]` (extractable with `extract_summary_from_error`). Independent sibling branches still run to completion before the workflow fails.
- **Task retries**: `run_task(..., max_attempts=1)` defaults to a single attempt so deterministic pipeline errors fail fast; increase `max_attempts` for transient I/O retries.
- **Worker pools**: Override `task_queue = "gpu"` on a `LuigiTask` and spin up specialized activity-only workers with `create_worker(client, task_queue="gpu", include_workflows=False)`.
