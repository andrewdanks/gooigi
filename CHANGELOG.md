# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.1.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.2.1] - 2026-12-21

### Added
- `param(significant=False)` field helper to exclude non-identity parameters from `TaskSpec.task_id()` and `display_name()` while preserving them on task instantiation.
- `ExternalTask` and `WrapperTask` base classes matching classic Luigi semantics.
- `FsspecTarget` (via optional `gooigi[storage]` extra) for S3, GCS, Azure, HDFS, and in-memory targets with atomic temp-sibling writes where supported.
- `TaskConfig` fields: `non_retryable_error_types`, `auto_heartbeat`, and `verify_complete` (post-`run()` target verification raising non-retryable `IncompleteTargetError` if `output()` is still incomplete).
- `ResourceManagerWorkflow` FIFO waiter fairness, configurable lease TTLs (`lease_ttl_seconds`) with automatic reaping of orphaned leases, `renew` signal, and `ensure_resource_manager(..., sync_capacity=True)`.
- Production client & worker helpers: `connect_client()` (Temporal Cloud API keys, TLS, mTLS, env var fallbacks), `schedule_task()`, `run_backfill()`, and extended `create_worker()` tuning (`max_concurrent_workflow_tasks`, `graceful_shutdown_timeout`, `activity_executor`, `interceptors`).
- `gooigi worker` CLI subcommand and shared TLS/mTLS/API-key flags across `gooigi`, `gooigi worker`, and `gooigi ui`.
- Web UI hardening: `--read-only` mode, `--allowed-modules` import allowlist, same-origin CSRF `Origin` validation on mutating `POST` routes, non-localhost security warning, single-quote HTML escaping, delegated event handlers, and modern emerald + slate palette matching the MkDocs documentation.
- Production Deployment guide (`docs/guides/production.md`) and refreshed documentation suite with a cohesive emerald + slate Material theme.

### Fixed
- `ResourceManagerWorkflow` Continue-As-New deadlock under active contention: `acquire()` now yields `False` when CAN rotation is pending and `acquire_resources` retries cleanly.
- `DAGWorkflow` cascading Merkle version propagation through unversioned intermediate tasks (`A(v2) -> B(version=None) -> C(v1)`).
- Shielded resource lease release (`asyncio.shield`) on task cancellation and bounded Temporal UI Current Details Markdown summaries (capped at 100 tasks / 100 edges).
- Loosened `temporalio` lower bound from `>=1.37.0` to `>=1.10.0` in `pyproject.toml`.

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
