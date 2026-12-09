# Temporal-Luigi

A minimal Python re-implementation of Spotify's **Luigi** backed by **Temporal** (`temporalio`).

Write plain Python `@dataclass` tasks using Luigi's `requires()` / `output()` / `input()` / `run()` model — with zero `temporalio` imports — while Temporal handles durable execution, retries, resource leases, and live observability.

## Luigi Features

* **Declarative DAGs**: `requires()`, `output()`, `input()`, `complete()`, and `run()` with single, `list`, and `dict` dependencies/targets.
* **Atomic `LocalTarget`**: `temporary_path()`, `write_text()`, and `write_json()` write via temp files + `os.replace()`.
* **Backward pruning & diamond dedup**: Completed tasks are pruned as `ALREADY_DONE`; shared upstream tasks run once per DAG.
* **Dynamic `yield` dependencies**: Yield tasks mid-`run()` and receive their outputs directly (`a, b = yield [TaskA(), TaskB()]`), with cycle detection.
* **Global logical resources**: `TaskConfig(resources={"db": 2})` enforces cluster-wide concurrency limits.
* **Live progress & ASCII summary**: `set_status_message()`, `set_progress_percentage()`, and Luigi's classic execution summary box with sibling fault isolation.

## Beyond Classic Luigi

* **Durable crash recovery**: No fragile `luigid` daemon — workflow state replays cleanly across orchestrator crashes without restarting finished tasks.
* **Heartbeat checkpoints & mid-work resume**: Persist progress with `set_checkpoint()` and resume on retry via `get_last_checkpoint()`.
* **Cascading Merkle target versioning**: Set `TaskConfig(version="2")` on an upstream task to automatically invalidate and recompute downstream outputs while untouched branches stay `ALREADY_DONE`.
* **Per-task retries, timeouts & worker pools**: Configure `max_attempts`, backoff, timeouts, and `task_queue` (e.g. `"gpu"`) via `TaskConfig`.
* **Rich Temporal Web UI**: Human-readable activity summaries, live Markdown DAG status tables (`set_current_details()`), and failed workflows carrying both the ASCII box and structured `ExecutionSummary`.

## Quickstart

```bash
uv sync

# Run the test suite (zero external setup via WorkflowEnvironment.start_local())
uv run pytest

# Run all 5 demos locally
uv run python examples/demo_pipeline.py

# Or run against `temporal server start-dev` to inspect everything in the Web UI (localhost:8233)
uv run python -m examples.demo_pipeline --target-host localhost:7233

# Run a single task via the CLI
uv run temporal-luigi examples.demo_pipeline:DailyReport --local \
  --param date=2026-01-15 --param work_dir=/tmp/temporal_luigi_cli --resource db=2
```

## Architecture

| Luigi Concept | Temporal Primitive | Module |
|---|---|---|
| `LuigiTask` + `TaskConfig` | Plain Python `@dataclass` (zero `temporalio` imports) | `src/temporal_luigi/task.py` |
| Task identity & wire format | `TaskSpec` + deterministic SHA-256 `task_id()` | `src/temporal_luigi/spec.py` |
| User code & I/O | `LuigiActivities` (`is_complete`, `requires`, `run`) | `src/temporal_luigi/activities.py` |
| DAG interpreter & versioning | `LuigiDAGWorkflow` (pruning, `_in_flight` dedup, Merkle hashes) | `src/temporal_luigi/workflow.py` |
| Dynamic `yield` dependencies | `@workflow.update` (`add_dynamic_deps`) + cycle validator | `src/temporal_luigi/workflow.py` |
| Live progress & summary | `@workflow.query`, `set_current_details()`, & heartbeats | `src/temporal_luigi/models.py` |
| Global logical resources | `ResourceManagerWorkflow` Entity Workflow + Continue-As-New | `src/temporal_luigi/resources.py` |
| Worker pools | Activity `task_queue` routing | `src/temporal_luigi/worker.py` |

## Limitations & Production Tradeoffs

Intentionally kept compact for learning and blog excerpts:

* **Single-DAG deduplication**: `_in_flight` deduplicates within one workflow run, not across concurrent DAGs (Child Workflows don't yet support `WorkflowIdConflictPolicy.USE_EXISTING` — see [temporalio/features#558](https://github.com/temporalio/features/issues/558)).
* **History size (~50k events)**: A single `LuigiDAGWorkflow` fits roughly 1,500–2,500 tasks; larger DAGs should split sub-DAGs into Child Workflows or use Local Activities for `is_complete`/`requires`.
* **Thread-based execution (`asyncio.to_thread`)**: Enables async `Client` Updates for `yield`, but shares the GIL, cannot `SIGKILL` hung threads, and background heartbeats won't detect deadlocks inside user `run()` code.
* **Dynamic `yield` holds an activity slot**: Route parent generator tasks and leaf tasks to separate queues if fan-in could saturate a small worker pool.
* **Hard workflow termination & leases**: Normal failures/cancellations release leases in `finally:`, but force-terminating a workflow skips it — add lease TTLs and a FIFO/priority queue to `ResourceManagerWorkflow` for production.
* **Omitted Luigi extras**: No `WrapperTask`, `ExternalTask`, `RangeDaily`, cloud targets (`S3Target`, etc.), `significant=False` params, or post-`run()` `complete()` verification.
