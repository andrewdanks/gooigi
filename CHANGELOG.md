# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.2] - 2026-12-21

### Added
- Per-task-class Prometheus/OpenTelemetry metrics on Temporal's workflow and activity meters (`gooigi_task_outcomes`, `gooigi_task_run_attempts`, `gooigi_task_run_duration`) labeled by `task_class`.
- `TEMPORAL_PROMETHEUS_ADDRESS` environment variable fallback in `connect_client()` and Prometheus bind address logging on `gooigi worker` startup.

## [0.2.1] - 2026-12-21

### Added
- `Task.fingerprint(length=12)`: pure-Python SHA-256 hash of a task's `task_id()` and its static `requires()` subgraph for cascading target invalidation via output paths or table names.

### Removed
- Sidecar-based target versioning (`TaskConfig.version`, `Target.version_matches()`, `Target.record_version()`, `LocalTarget.meta_path()`, `FsspecTarget.meta_path()`, `Task.complete_for_version()`, `Task.record_output_version()`, `UnversionedTargetError`, and workflow-level Merkle version resolution). Use `Task.fingerprint()` in `output()` instead.

## [0.2.0] - 2026-12-18

### Added
- `param(significant=False)` field helper to exclude non-identity parameters from `TaskSpec.task_id()` and `display_name()` while preserving them on task instantiation.
- `ExternalTask` and `WrapperTask` base classes matching classic Luigi semantics.
- `FsspecTarget` (via optional `gooigi[storage]` extra) for S3, GCS, Azure, HDFS, and in-memory targets, plus `read_bytes()` / `write_bytes()` on both `LocalTarget` and `FsspecTarget`.
- `UUID` and `Decimal` parameter serialization in `gooigi.codec` and UI task field introspection.
- `TaskConfig` fields: `non_retryable_error_types`, `auto_heartbeat`, and `verify_complete` (post-`run()` target verification raising non-retryable `IncompleteTargetError` if `output()` is still incomplete).
- `ResourceManagerWorkflow` FIFO waiter fairness, configurable lease TTLs (`lease_ttl_seconds`) with automatic reaping of orphaned leases, `renew_lease` update for fenced lease renewal, and `ensure_resource_manager(..., sync_capacity=True)`.
- Production client & worker helpers: `connect_client()` (Temporal Cloud API keys, TLS, mTLS, env var fallbacks), `deterministic_workflow_id()`, `run_task(..., deduplicate=True)`, `schedule_task()` (default `ScheduleOverlapPolicy.SKIP` and `logical_date_param` injection), `run_backfill()`, `GOOIGI_TASK_FAMILY_ATTR` search attribute, and worker `allowed_modules` + `activity_executor` wiring.
- `gooigi worker` CLI subcommand (with `--allowed-modules`) and shared TLS/mTLS/API-key flags across `gooigi`, `gooigi worker`, and `gooigi ui`.
- Web UI hardening: refuses non-loopback binds (for both `gooigi ui` and embedded `gooigi --local --ui`) unless `--read-only`, `--allowed-modules`, or `--unsafe-allow-all-modules` is set; `--read-only` also blocks `GET /api/tasks/inspect`; enforces same-origin `Origin` checks (rejecting `Origin: null`) and `X-Gooigi-Request` on mutating `POST` routes and `/api/tasks/inspect`; adds `TrustedHostMiddleware` (`--allowed-hosts`), `X-Frame-Options: DENY`, and strict CSP (`script-src 'self'`) with split `app.css`/`app.js` static assets; verifies Temporal `workflow_type` on mutations and `allowed_modules` on `rerun_run`; supports workflow IDs containing `/` and cursor pagination (`next_page_token`).
- `run_backfill()` parity with `run_task()` (`deduplicate`, `id_conflict_policy`, `id_reuse_policy`, `max_dynamic_waves`, `lease_renew_interval_seconds`).
- `argparse` root subcommand help (`run`, `worker`, `ui`, `schedule`, `backfill`) preserving shorthand `gooigi module:Task`.
- `SECURITY.md` documenting Temporal namespace IAM, worker module imports, and Web UI trust boundaries.
- Recorded `DAGWorkflow` and `ResourceManagerWorkflow` histories (`tests/histories/`) with Temporal `Replayer` determinism tests in CI (`tests/test_replay.py`).
- Production Deployment guide (`docs/guides/production.md`) and refreshed documentation suite with a cohesive emerald + slate Material theme.

### Fixed
- **Cancelled waiter lease leak**: `ResourceManagerWorkflow.release()` now cancels queued waiters and records a bounded cancelled-lease set so a `DAGWorkflow` cancelled while blocked in `acquire_resources` never leaks a lease when the current holder finishes.
- **Target versioning verification order & errors**: `GooigiActivities.run()` now verifies output existence before writing version metadata sidecars (avoiding orphan `.gooigi-meta.json` files) and fails fast with non-retryable `UnversionedTargetError` when a task under cascading versioning uses a custom `Target` lacking `version_matches()` / `record_version()`.
- **Canonical `task_id()` & immutable `FsspecTarget`**: `TaskSpec.from_task()` coerces `int` to `float` for `float`-annotated fields so `1` and `1.0` share identity; `FsspecTarget.storage_options` is now wrapped in `MappingProxyType` and hashable.
- **UI history reconstruction & scaling**: bounded paged `fetch_history_events()`, single-event start read for `rerun_run()`, canceled/terminated/timed-out workflow terminalization, short-TTL negative cache, logged decode/query errors surfaced as `snapshot_error`, non-blocking `asyncio.to_thread` imports in `trigger_run()`, and bounded `list_resources()` concurrency.
- **Fenced resource leases**: `DAGWorkflow` now renews leases via the `renew_lease` update activity and cancels/fails the running task (`ResourceLeaseLost`) if a lease expires or is revoked instead of swallowing renewal errors.
- **Missing resource manager errors**: Tasks declaring `resources` without a configured `resource_manager_id` now fail immediately with a clear error; missing `ResourceManagerWorkflow` instances fail fast with non-retryable `ResourceManagerNotFound`.
- **Capacity reduction unblocking**: `ResourceManagerWorkflow.set_capacity` now immediately fails waiting `acquire` calls whose requests can never fit the updated capacity (including capacity `0`).
- **Default check retries**: Transient `is_complete()` and `requires()` failures now retry by default (`check_max_attempts=3`), while `run()` continues to default to `1` attempt (`max_attempts=1`).
- **CLI `--param` parsing**: Typed dataclass annotations now take precedence over eager JSON parsing so numeric strings stay `str` while `list`, `dict`, and `bool` accept JSON/boolean syntax.
- **UI rerun & history parsing**: `rerun_run` and `_parse_spec_dict` now preserve `insignificant_params` (keeping `task_id()` identical), retry backoff settings, `max_dynamic_waves`, `lease_renew_interval_seconds`, `check_max_attempts`, and `logical_date_param`.
- **Atomic `LocalTarget.open("w")` & `FsspecTarget` writes**: `LocalTarget.open("w"/"wb"/"x"/"xb")` now writes atomically via a sibling temp file + `os.replace()` on close; `FsspecTarget` performs single PUT writes on `s3`/`gs`/`gcs`/`az`/`abfs` and cleans up + reraises on rename-capable backends without double-writing.
- **Fail-closed `Target.version_matches()`**: Base `Target.version_matches()` now returns `False` instead of silently ignoring the version and returning `exists()`.
- **Worker `activity_executor`**: Synchronous task methods now execute on the configured `activity_executor` (preserving `contextvars`).
- `ResourceManagerWorkflow` Continue-As-New deadlock under active contention: `acquire()` now yields `False` when CAN rotation is pending and `acquire_resources` retries cleanly.
- `DAGWorkflow` cascading Merkle version propagation through unversioned intermediate tasks (`A(v2) -> B(version=None) -> C(v1)`).
- Shielded resource lease release (`asyncio.shield`) on task cancellation and bounded Temporal UI Current Details Markdown summaries (capped at 100 tasks / 100 edges).
- Pinned `temporalio>=1.37.0,<2` in `pyproject.toml`.

## [0.1.0] - 2026-12-08

### Added
- Core task and target abstractions (`Task`, `Target`, `LocalTarget`) with zero `temporalio` imports.
- Deterministic `TaskSpec` serialization with SHA-256 `task_id()` and concise `display_name()`.
- `DAGWorkflow` durable DAG interpreter supporting backward pruning, diamond deduplication, fault isolation, live `get_summary` Query, and Temporal Web UI Current Details Markdown tables.
- Dynamic `yield` dependency support via `@workflow.update` (`add_dynamic_deps`) with cycle-detecting validator and automatic Activity heartbeating.
- `ResourceManagerWorkflow` Entity Workflow for global logical resource limits with atomic multi-resource acquisition, idempotent leases, and automatic Continue-As-New.
- Worker helpers (`create_worker`, `ensure_resource_manager`, `run_task`, `extract_summary_from_error`) and specialized activity-only worker pool routing via `task_queue`.
- Nostalgic Luigi-style ASCII execution summary formatter (`ExecutionSummary.format_ascii()`).
- CLI runner (`gooigi` and `python -m gooigi`) with `--local` ephemeral mode.
