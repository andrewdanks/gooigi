# Temporal-Luigi

A clean, minimal, well-tested Python re-implementation of Spotify's **Luigi** data orchestration engine backed by **Temporal** (`temporalio`).

Pipeline authors write plain Python `@dataclass(frozen=True)` tasks using Luigi's familiar `requires()` / `output()` / `run()` mental model—with **zero** `temporalio` imports in user task code—while Temporal handles durable execution, diamond DAG deduplication, dynamic `yield` dependencies, global logical resources, and live observability.

![Temporal-Luigi Web UI showing an interactive DAG graph, task statuses, and full Python stack trace inspector](images/ui-screenshot.jpg)

## Why Temporal-Luigi?

- **Clean separation of concerns**: User tasks live in plain Python dataclasses with zero Temporal determinism constraints; all I/O runs inside Activities.
- **Backward pruning & diamond deduplication**: Already-complete targets short-circuit upstream traversal, and shared upstream tasks execute at most once per DAG run.
- **Dynamic `yield` dependencies**: Tasks may `yield` newly discovered dependencies mid-`run()` using Temporal Workflow Updates with cycle-detecting validators and automatic heartbeating.
- **Global logical resources**: Model Luigi's `resources = {"db": 2}` across concurrent DAGs using an Entity Workflow (`ResourceManagerWorkflow`) with atomic multi-resource acquisition and Continue-As-New.
- **First-class observability**: Live `get_summary` Queries, Markdown status tables rendered directly in the Temporal Web UI, and Luigi's classic ASCII execution summary box.

## Next Steps

- [Getting Started](getting-started.md) — install `temporal-luigi` and run your first DAG.
- [Architecture](architecture.md) — see how Luigi concepts map onto Temporal primitives.
- [CLI Reference](cli.md) — execute tasks from the command line.
- [API Reference](reference.md) — full documentation for all public classes and helpers.
