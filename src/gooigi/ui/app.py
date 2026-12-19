"""Starlette + Uvicorn web server for the Gooigi UI."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Sequence
import contextlib
from importlib import resources as importlib_resources
from importlib.metadata import PackageNotFoundError, version
import json
import os
from pathlib import Path
import sys
from typing import Any
from urllib.parse import urlparse
import webbrowser

from starlette.applications import Starlette
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import Route
from temporalio.client import Client, TLSConfig
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError
import uvicorn

from gooigi.ui.service import (
    GooigiInspector,
    inspect_task_spec,
    is_not_found_error,
)
from gooigi.worker import connect_client

_LOCAL_BIND_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})


def _package_version() -> str:
    try:
        return version("gooigi")
    except PackageNotFoundError:  # pragma: no cover
        return "0.0.0"


def _load_index_html() -> str:
    return (
        importlib_resources.files("gooigi.ui")
        .joinpath("static", "index.html")
        .read_text(encoding="utf-8")
    )


def _get_inspector(request: Request) -> GooigiInspector:
    inspector: GooigiInspector = request.app.state.inspector
    return inspector


def _check_mutation_allowed(request: Request) -> JSONResponse | None:
    """Enforce read-only mode, same-origin, and custom-header CSRF checks on POSTs."""
    if getattr(request.app.state, "read_only", False):
        return JSONResponse(
            {"error": "Gooigi UI is running in read-only mode."},
            status_code=403,
        )

    origin = request.headers.get("origin")
    host = request.headers.get("host")
    if origin is not None:
        stripped = origin.strip()
        if not stripped or stripped.lower() == "null":
            return JSONResponse(
                {"error": "Cross-origin POST request rejected."},
                status_code=403,
            )
        parsed = urlparse(stripped)
        if not parsed.netloc or (host and parsed.netloc.lower() != host.lower()):
            return JSONResponse(
                {"error": "Cross-origin POST request rejected."},
                status_code=403,
            )

    if not request.headers.get("x-gooigi-request", "").strip():
        return JSONResponse(
            {"error": "Missing required X-Gooigi-Request header."},
            status_code=403,
        )
    return None


async def _index(request: Request) -> Response:
    html: str = request.app.state.index_html
    return HTMLResponse(html)


async def _health(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    return JSONResponse(
        {
            "status": "ok",
            "namespace": inspector.client.namespace,
            "target_host": request.app.state.target_host,
            "version": _package_version(),
            "read_only": bool(getattr(request.app.state, "read_only", False)),
        }
    )


async def _list_runs(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    raw_limit = request.query_params.get("limit", "50")
    try:
        limit = max(1, min(int(raw_limit), 200))
    except ValueError:
        return JSONResponse(
            {"error": f"Invalid limit {raw_limit!r}; expected an integer."},
            status_code=400,
        )

    status = request.query_params.get("status") or None
    try:
        runs = await inspector.list_runs(limit=limit, status=status)
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except RPCError as err:
        return JSONResponse({"error": str(err)}, status_code=502)

    return JSONResponse({"runs": runs})


async def _get_run(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    workflow_id = request.path_params["workflow_id"]
    run_id = request.query_params.get("run_id") or None
    try:
        detail = await inspector.get_run_detail(workflow_id, run_id=run_id)
    except Exception as err:
        if is_not_found_error(err):
            return JSONResponse(
                {"error": f"Workflow {workflow_id!r} not found."},
                status_code=404,
            )
        if isinstance(err, RPCError):
            return JSONResponse({"error": str(err)}, status_code=502)
        raise

    return JSONResponse(detail)


async def _cancel_run(request: Request) -> JSONResponse:
    blocked = _check_mutation_allowed(request)
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    workflow_id = request.path_params["workflow_id"]
    run_id = request.query_params.get("run_id") or None
    try:
        await inspector.cancel_run(workflow_id, run_id=run_id)
    except Exception as err:
        if is_not_found_error(err):
            return JSONResponse(
                {"error": f"Workflow {workflow_id!r} not found."},
                status_code=404,
            )
        if isinstance(err, RPCError):
            return JSONResponse({"error": str(err)}, status_code=502)
        raise

    return JSONResponse({"status": "cancel_requested", "workflow_id": workflow_id})


async def _list_resources(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    try:
        managers = await inspector.list_resources()
    except RPCError as err:
        return JSONResponse({"error": str(err)}, status_code=502)

    return JSONResponse({"managers": managers})


async def _update_capacity(request: Request) -> JSONResponse:
    blocked = _check_mutation_allowed(request)
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    workflow_id = request.path_params["workflow_id"]
    try:
        body: Any = await request.json()
    except (json.JSONDecodeError, ValueError):
        return JSONResponse({"error": "Invalid JSON request body."}, status_code=400)

    if not isinstance(body, dict) or not isinstance(body.get("capacity"), dict):
        return JSONResponse(
            {"error": "Expected JSON object with a 'capacity' mapping."},
            status_code=400,
        )

    try:
        await inspector.update_resource_capacity(workflow_id, body["capacity"])
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except Exception as err:
        if is_not_found_error(err):
            return JSONResponse(
                {"error": f"Resource manager {workflow_id!r} not found."},
                status_code=404,
            )
        if isinstance(err, RPCError):
            return JSONResponse({"error": str(err)}, status_code=502)
        raise

    return JSONResponse({"status": "updated", "workflow_id": workflow_id})


async def _rerun_run(request: Request) -> JSONResponse:
    blocked = _check_mutation_allowed(request)
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    workflow_id = request.path_params["workflow_id"]
    run_id = request.query_params.get("run_id") or None

    raw_body = await request.body()
    body: dict[str, Any] = {}
    if raw_body.strip():
        try:
            parsed: Any = json.loads(raw_body)
        except json.JSONDecodeError:
            return JSONResponse(
                {"error": "Invalid JSON request body."}, status_code=400
            )
        if not isinstance(parsed, dict):
            return JSONResponse(
                {"error": "Expected JSON object body."}, status_code=400
            )
        body = parsed

    params_override = body.get("params")
    if params_override is not None and not isinstance(params_override, dict):
        return JSONResponse(
            {"error": "'params' must be a JSON object."}, status_code=400
        )

    max_attempts = body.get("max_attempts")
    if max_attempts is not None and (
        isinstance(max_attempts, bool) or not isinstance(max_attempts, int)
    ):
        return JSONResponse(
            {"error": "'max_attempts' must be an integer."}, status_code=400
        )

    try:
        result = await inspector.rerun_run(
            workflow_id,
            run_id=run_id,
            params_override=params_override,
            task_queue_override=body.get("task_queue"),
            resource_manager_id_override=body.get("resource_manager_id"),
            max_attempts_override=max_attempts,
        )
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except WorkflowAlreadyStartedError as err:
        return JSONResponse({"error": str(err)}, status_code=409)
    except Exception as err:
        if is_not_found_error(err):
            return JSONResponse(
                {"error": f"Workflow {workflow_id!r} not found."},
                status_code=404,
            )
        if isinstance(err, RPCError):
            return JSONResponse({"error": str(err)}, status_code=502)
        raise

    return JSONResponse(result, status_code=201)


async def _trigger_run(request: Request) -> JSONResponse:
    blocked = _check_mutation_allowed(request)
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    try:
        body: Any = await request.json()
    except (json.JSONDecodeError, ValueError):
        return JSONResponse({"error": "Invalid JSON request body."}, status_code=400)

    if not isinstance(body, dict) or not isinstance(body.get("task"), str):
        return JSONResponse(
            {"error": "Expected JSON object with string 'task' ('module:ClassName')."},
            status_code=400,
        )

    params = body.get("params", {})
    if not isinstance(params, dict):
        return JSONResponse(
            {"error": "'params' must be a JSON object."}, status_code=400
        )

    max_attempts = body.get("max_attempts", 1)
    if isinstance(max_attempts, bool) or not isinstance(max_attempts, int):
        return JSONResponse(
            {"error": "'max_attempts' must be an integer."}, status_code=400
        )

    config_override = body.get("config")
    if config_override is not None and not isinstance(config_override, dict):
        return JSONResponse(
            {"error": "'config' must be a JSON object."}, status_code=400
        )

    try:
        result = await inspector.trigger_run(
            task=body["task"],
            params=params,
            task_queue=str(body.get("task_queue") or "default"),
            resource_manager_id=body.get("resource_manager_id"),
            workflow_id=body.get("workflow_id"),
            max_attempts=max_attempts,
            fail_workflow_on_task_error=bool(
                body.get("fail_workflow_on_task_error", True)
            ),
            config_override=config_override,
        )
    except PermissionError as err:
        return JSONResponse({"error": str(err)}, status_code=403)
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except WorkflowAlreadyStartedError as err:
        return JSONResponse({"error": str(err)}, status_code=409)
    except RPCError as err:
        return JSONResponse({"error": str(err)}, status_code=502)

    return JSONResponse(result, status_code=201)


async def _inspect_task(request: Request) -> JSONResponse:
    spec_str = request.query_params.get("spec", "").strip()
    if not spec_str:
        return JSONResponse(
            {"error": "Missing required 'spec' query parameter ('module:ClassName')."},
            status_code=400,
        )
    allowed_modules: Sequence[str] | None = getattr(
        request.app.state, "allowed_modules", None
    )
    try:
        info = await asyncio.to_thread(
            inspect_task_spec, spec_str, allowed_modules=allowed_modules
        )
    except PermissionError as err:
        return JSONResponse({"error": str(err)}, status_code=403)
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    return JSONResponse(info)


def _routes() -> list[Route]:
    return [
        Route("/", _index, methods=["GET"]),
        Route("/api/health", _health, methods=["GET"]),
        Route("/api/tasks/inspect", _inspect_task, methods=["GET"]),
        Route("/api/runs", _list_runs, methods=["GET"]),
        Route("/api/runs/trigger", _trigger_run, methods=["POST"]),
        Route("/api/runs/{workflow_id}", _get_run, methods=["GET"]),
        Route("/api/runs/{workflow_id}/cancel", _cancel_run, methods=["POST"]),
        Route("/api/runs/{workflow_id}/rerun", _rerun_run, methods=["POST"]),
        Route("/api/resources", _list_resources, methods=["GET"]),
        Route(
            "/api/resources/{workflow_id}/capacity",
            _update_capacity,
            methods=["POST"],
        ),
    ]


def create_ui_app(
    client: Client,
    *,
    target_host: str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
) -> Starlette:
    """Create a Starlette ASGI app backed by an existing Temporal :class:`Client`."""
    app = Starlette(routes=_routes())
    allowed = tuple(allowed_modules) if allowed_modules is not None else None
    app.state.inspector = GooigiInspector(client, allowed_modules=allowed)
    app.state.target_host = target_host or "local"
    app.state.read_only = read_only
    app.state.allowed_modules = allowed
    app.state.index_html = _load_index_html()
    return app


def create_ui_app_from_config(
    *,
    target_host: str | None = None,
    namespace: str | None = None,
    api_key: str | None = None,
    tls: bool | TLSConfig | None = None,
    tls_client_cert: str | Path | None = None,
    tls_client_key: str | Path | None = None,
    tls_server_root_ca: str | Path | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
) -> Starlette:
    """Create a Starlette ASGI app that connects to Temporal during lifespan startup."""
    allowed = tuple(allowed_modules) if allowed_modules is not None else None
    resolved_host = (
        target_host or os.environ.get("TEMPORAL_ADDRESS") or "localhost:7233"
    )

    @contextlib.asynccontextmanager
    async def lifespan(app: Starlette) -> AsyncIterator[None]:
        client = await connect_client(
            target_host,
            namespace=namespace,
            api_key=api_key,
            tls=tls,
            tls_client_cert=tls_client_cert,
            tls_client_key=tls_client_key,
            tls_server_root_ca=tls_server_root_ca,
        )
        app.state.inspector = GooigiInspector(client, allowed_modules=allowed)
        app.state.target_host = resolved_host
        app.state.read_only = read_only
        app.state.allowed_modules = allowed
        app.state.index_html = _load_index_html()
        yield

    return Starlette(routes=_routes(), lifespan=lifespan)


@contextlib.asynccontextmanager
async def running_ui_server(
    client: Client,
    *,
    host: str = "127.0.0.1",
    port: int = 8082,
    target_host: str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
) -> AsyncIterator[str]:
    """Run the UI server in the current asyncio loop as an async context manager."""
    app = create_ui_app(
        client,
        target_host=target_host,
        read_only=read_only,
        allowed_modules=allowed_modules,
    )
    config = uvicorn.Config(app, host=host, port=port, log_level="warning")
    server = uvicorn.Server(config)
    task = asyncio.create_task(server.serve())
    while not server.started and not task.done():
        await asyncio.sleep(0.05)
    if task.done():
        exc = task.exception()
        if exc is not None:
            raise exc
    url = f"http://{host}:{port}"
    try:
        yield url
    finally:
        server.should_exit = True
        await task


def run_ui_server(
    *,
    target_host: str | None = None,
    namespace: str | None = None,
    api_key: str | None = None,
    tls: bool | TLSConfig | None = None,
    tls_client_cert: str | Path | None = None,
    tls_client_key: str | Path | None = None,
    tls_server_root_ca: str | Path | None = None,
    host: str = "127.0.0.1",
    port: int = 8082,
    open_browser: bool = False,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
) -> None:
    """Start the standalone Gooigi Web UI server."""
    if (
        host not in _LOCAL_BIND_HOSTS
        and not read_only
        and allowed_modules is None
        and not unsafe_allow_all_modules
    ):
        raise ValueError(
            f"Refusing to bind Gooigi UI to non-loopback host {host!r} without "
            "--read-only, --allowed-modules, or --unsafe-allow-all-modules."
        )
    if host not in _LOCAL_BIND_HOSTS and unsafe_allow_all_modules and not read_only:
        print(
            "WARNING: Gooigi UI is bound to a non-localhost interface with "
            "--unsafe-allow-all-modules. Place it behind an authenticating "
            "reverse proxy.",
            file=sys.stderr,
        )

    app = create_ui_app_from_config(
        target_host=target_host,
        namespace=namespace,
        api_key=api_key,
        tls=tls,
        tls_client_cert=tls_client_cert,
        tls_client_key=tls_client_key,
        tls_server_root_ca=tls_server_root_ca,
        read_only=read_only,
        allowed_modules=allowed_modules,
    )
    resolved_host = (
        target_host or os.environ.get("TEMPORAL_ADDRESS") or "localhost:7233"
    )
    resolved_ns = namespace or os.environ.get("TEMPORAL_NAMESPACE") or "default"
    url = f"http://{host}:{port}"
    print(f"Gooigi UI running at {url}")
    print(f"Connected to Temporal at {resolved_host} (namespace: {resolved_ns})")
    if open_browser:
        webbrowser.open(url)
    uvicorn.run(app, host=host, port=port, log_level="warning")
