# CLI Reference

Temporal-Luigi ships with both a `temporal-luigi` console script and `python -m temporal_luigi`.

## Usage

```bash
temporal-luigi MODULE:CLASS [OPTIONS]
# or
python -m temporal_luigi MODULE:CLASS [OPTIONS]
```

## Options

| Flag | Default | Description |
|---|---|---|
| `--version` | — | Show the installed `temporal-luigi` version and exit. |
| `--param KEY=VALUE` | `[]` | Task parameter (JSON-parsed if valid JSON, otherwise kept as a string, then decoded against the task's type annotations such as `date`, `datetime`, `timedelta`, `Enum`, `Path`, etc.). Repeatable. |
| `--local` | `False` | Run against an ephemeral local Temporal dev server and embedded worker. |
| `--ui` | `False` | With `--local`, launch the optional Web UI server and keep it open after completion. |
| `--ui-host HOST` | `127.0.0.1` | Host interface for the embedded `--ui` server. |
| `--ui-port PORT` | `8082` | Port for the embedded `--ui` server. |
| `--target-host HOST` | `localhost:7233` | Temporal server address when not using `--local`. |
| `--namespace NS` | `default` | Temporal namespace. |
| `--task-queue QUEUE` | `default` | Temporal task queue. |
| `--resource NAME=CAPACITY` | `[]` | Configure global logical resource capacity (non-negative integer). Repeatable. |
| `--resource-manager-id ID` | `luigi-resource-manager` | Workflow ID for `ResourceManagerWorkflow`. |
| `--no-fail-on-error` | `False` | Complete the Temporal workflow even if tasks fail (returns summary instead of failing the workflow). |

## Exit Codes

- `0`: All scheduled tasks succeeded or were already complete.
- `1`: One or more tasks failed or were blocked by an upstream failure (the ASCII summary is printed to stdout).
- `2`: Invalid CLI arguments or malformed `MODULE:CLASS`, `--param`, or `--resource` values.

## Examples

Run the demo `DailyReport` task locally with no external server:

```bash
uv run temporal-luigi examples.demo_pipeline:DailyReport --local \
  --param date=2026-01-15 \
  --param work_dir=/tmp/temporal_luigi_cli \
  --resource db=2
```

Run against a running Temporal server (`temporal server start-dev`):

```bash
uv run temporal-luigi examples.demo_pipeline:DailyReport \
  --target-host localhost:7233 \
  --param date=2026-01-15 \
  --param work_dir=/tmp/temporal_luigi_cli \
  --resource db=2
```

## Web UI Server (`temporal-luigi[ui]`)

Install the optional UI dependencies (`pip install "temporal-luigi[ui]"` or `uv sync --extra ui`) and launch the stateless Web UI against any Temporal server:

```bash
temporal-luigi ui --target-host localhost:7233 --namespace default --port 8082
```

| Flag | Default | Description |
|---|---|---|
| `--target-host HOST` | `localhost:7233` | Temporal server address. |
| `--namespace NS` | `default` | Temporal namespace. |
| `--host HOST` | `127.0.0.1` | Interface to bind the HTTP server to. |
| `--port PORT` | `8082` | HTTP port for the Web UI. |
| `--open` | `False` | Open the Web UI in your default browser on startup. |

You can also inspect an ephemeral local run directly in the browser using `--local --ui`:

```bash
temporal-luigi examples.demo_pipeline:DailyReport --local --ui \
  --param date=2026-01-15 \
  --param work_dir=/tmp/temporal_luigi_cli \
  --resource db=2
```
