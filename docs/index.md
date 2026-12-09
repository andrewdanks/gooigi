![Gooigi](images/logo-light.svg#only-light){ width="340" }
![Gooigi](images/logo-dark.svg#only-dark){ width="340" }

A modern Python re-implementation of Spotify's **[Luigi](https://github.com/spotify/luigi)** backed by **[Temporal](https://github.com/temporalio/temporal)**.

Luigi was once the most widely adopted Python workflow engine — powering production data pipelines at Stripe, Spotify, Foursquare, SeatGeek, and many others. It got a lot of core concepts right: its Make-style, target-driven `requires()` / `output()` / `input()` / `run()` model is intuitive, composable, and easy to build with. Where classic Luigi fell short was the runtime: it lacked true distributed execution and depended on a single-process central scheduler (`luigid`) that couldn't scale horizontally.

Modern orchestrators exist, but most follow very different philosophies and semantics — Airflow, for instance, centers around schedule-driven imperative DAGs rather than target-driven backward resolution. And while you *could* build pipelines directly on Temporal, raw Temporal is general-purpose: it isn't data-centric, has no built-in concept of targets or assets, and requires data engineers to learn replay determinism and low-level orchestration primitives that aren't directly relevant to writing pipelines.

**Gooigi** keeps Luigi's clean mental model and brings it onto a durable, distributed runtime with modern Python idioms: write plain `@dataclass(frozen=True)` tasks with zero `temporalio` imports while Temporal provides distributed worker pools, horizontally scalable scheduling, durable crash recovery, retries, resource leases, and live observability. For teams still running legacy Luigi, it offers a practical pathway off the old scheduler that addresses many of its production pain points — and serves as a compact demonstration of the power and flexibility of **Durable Execution** (more in an upcoming blog post).

![Gooigi Web UI showing an interactive DAG graph, task statuses, and full Python stack trace inspector](images/ui-screenshot.jpg)

## Next Steps

- [Getting Started](getting-started.md) — install `gooigi` and run your first DAG.
- [Migrating from Luigi](migration-from-luigi.md) — translate existing Luigi tasks, targets, and workers to Gooigi.
- [Architecture](architecture.md) — see how Luigi concepts map onto Temporal primitives.
- [CLI Reference](cli.md) — execute tasks from the command line.
- [API Reference](reference.md) — full documentation for all public classes and helpers.
