# Security Policy

## Trust Boundary

Gooigi delegates authentication, authorization, and durability to **Temporal**. Your **Temporal namespace IAM** (mTLS certificates, Temporal Cloud API keys, and namespace-level RBAC) is the primary security boundary:

1. **Dynamic module imports on workers**: `DAGWorkflow` stores each task's `module` and `class_name` in Temporal workflow payloads (`TaskSpec`). Workers import that module path and instantiate the `Task` subclass when executing activities. Any principal with permission to start workflows in the namespace can cause workers polling that task queue to import and run `Task` subclasses installed in the worker environment.
   - **Mitigation**: Pass `--allowed-modules` to `gooigi worker` (or `allowed_modules=[...]` to `create_worker()`) in production so workers only import task modules from approved package prefixes.
2. **Gooigi Web UI is a second Temporal client**: The optional `gooigi ui` server holds Temporal client credentials for the configured namespace and can inspect runs, trigger ad-hoc tasks, re-run or cancel workflows, and modify `ResourceManagerWorkflow` capacities.
   - **Mitigation**:
     - Both standalone `gooigi ui` and embedded `gooigi --local --ui` refuse to bind to non-loopback interfaces (`0.0.0.0`, etc.) unless you explicitly pass `--read-only`, `--allowed-modules`, or `--unsafe-allow-all-modules`.
     - `--read-only` blocks both mutating `POST` routes and `GET /api/tasks/inspect` (preventing local module imports).
     - Mutating `POST` routes and `GET /api/tasks/inspect` enforce same-origin `Origin` checks (rejecting cross-origin and `Origin: null` requests) and require the `X-Gooigi-Request` custom header; `TrustedHostMiddleware` (configurable via `--allowed-hosts`) protects against DNS rebinding, and responses set `X-Frame-Options: DENY` and a strict `Content-Security-Policy` (`script-src 'self'`).
     - Mutations verify Temporal `workflow_type` (`DAGWorkflow` for cancel/rerun; `ResourceManagerWorkflow` for capacity updates), and `rerun` enforces `allowed_modules`.
     - Always place `gooigi ui` behind an authenticating reverse proxy when exposing it beyond `localhost`, and prefer `--read-only` for shared observability dashboards.
3. **Serialized parameters and target storage**: Task parameters, error tracebacks, and heartbeat checkpoints are stored in Temporal workflow history. Do not pass plaintext secrets or credentials as task parameters; inject credentials via environment variables, IAM roles, or secret managers inside your worker processes.

## Reporting a Vulnerability

Please report security issues privately via GitHub Security Advisories on the `andrewdanks/gooigi` repository rather than opening a public issue.
