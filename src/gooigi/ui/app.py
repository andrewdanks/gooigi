"""Starlette + Uvicorn web server for the Gooigi UI."""

from __future__ import annotations

import asyncio
from collections.abc import AsyncIterator, Mapping, Sequence
import contextlib
from importlib import resources as importlib_resources
import json
import logging
import os
from pathlib import Path
import sys
from typing import Any
from urllib.parse import urlparse
import webbrowser

from starlette.applications import Starlette
from starlette.middleware import Middleware
from starlette.requests import Request
from starlette.responses import HTMLResponse, JSONResponse, Response
from starlette.routing import Mount, Route
from starlette.staticfiles import StaticFiles
from starlette.types import ASGIApp, Message, Receive, Scope, Send
from temporalio.client import Client, TLSConfig
from temporalio.converter import DataConverter
from temporalio.exceptions import WorkflowAlreadyStartedError
from temporalio.service import RPCError
import uvicorn

from gooigi import __version__
from gooigi.ui.service import (
    GooigiInspector,
    inspect_task_spec,
    is_not_found_error,
)
from gooigi.worker import connect_client, load_data_converter

_LOCAL_BIND_HOSTS = frozenset({"127.0.0.1", "localhost", "::1"})
_WILDCARD_BIND_HOSTS = frozenset({"0.0.0.0", "::", ""})
_MAX_JSON_BODY_BYTES = 1_048_576  # 1 MiB cap for UI API POST payloads
_CSP_POLICY = (
    "default-src 'self'; "
    "script-src 'self'; "
    "style-src 'self' 'unsafe-inline'; "
    "img-src 'self' data:; "
    "font-src 'self' data:; "
    "connect-src 'self'; "
    "frame-ancestors 'none'; "
    "base-uri 'self'; "
    "form-action 'self'"
)

_logger = logging.getLogger(__name__)


def _static_dir() -> Path:
    return Path(str(importlib_resources.files("gooigi.ui").joinpath("static")))


def _load_index_html() -> str:
    return (_static_dir() / "index.html").read_text(encoding="utf-8")


def validate_ui_bind(
    host: str,
    *,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
) -> None:
    """Refuse unsafe non-loopback UI binds unless explicitly guarded."""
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


def _resolve_trusted_hosts(
    host: str,
    *,
    allowed_hosts: Sequence[str] | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
) -> tuple[str, ...] | None:
    if allowed_hosts is not None:
        cleaned = tuple(h.strip() for h in allowed_hosts if h.strip())
        if cleaned:
            return cleaned
    if host in _LOCAL_BIND_HOSTS:
        return ("127.0.0.1", "localhost", "::1")
    if host not in _WILDCARD_BIND_HOSTS:
        return (host, "127.0.0.1", "localhost", "::1")
    if read_only or allowed_modules is not None or unsafe_allow_all_modules:
        print(
            "WARNING: Gooigi UI is bound to a wildcard host without --allowed-hosts. "
            "Pass --allowed-hosts to protect against DNS rebinding.",
            file=sys.stderr,
        )
        return None
    return ("127.0.0.1", "localhost", "::1")


def _format_http_url(host: str, port: int) -> str:
    if ":" in host and not host.startswith("["):
        return f"http://[{host}]:{port}"
    return f"http://{host}:{port}"


def _extract_hostname_and_port(
    netloc: str, default_scheme: str = "http"
) -> tuple[str | None, int | None]:
    parsed = urlparse(f"{default_scheme}://{netloc}")
    try:
        port = parsed.port
    except ValueError:
        return None, None
    hostname = parsed.hostname
    if hostname is None:
        return None, None
    if port is None:
        port = 443 if default_scheme == "https" else 80
    return hostname.lower(), port


def _host_matches_pattern(hostname: str, pattern: str) -> bool:
    pat = pattern.strip().lower()
    if pat == "*":
        return True
    if pat.startswith("[") and pat.endswith("]"):
        pat = pat[1:-1]
    if pat.startswith("*."):
        suffix = pat[1:]
        return hostname.endswith(suffix) and len(hostname) > len(suffix)
    return hostname == pat


class _SecurityHeadersMiddleware:
    """Pure ASGI middleware attaching security headers to HTTP responses."""

    def __init__(self, app: ASGIApp) -> None:
        self.app = app

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if scope["type"] != "http":
            await self.app(scope, receive, send)
            return

        async def _send_with_headers(message: Message) -> None:
            if message["type"] == "http.response.start":
                headers = list(message.get("headers", ()))
                existing = {k.lower() for k, _ in headers}
                for name, value in (
                    (b"x-frame-options", b"DENY"),
                    (b"x-content-type-options", b"nosniff"),
                    (b"referrer-policy", b"same-origin"),
                    (b"content-security-policy", _CSP_POLICY.encode("ascii")),
                ):
                    if name not in existing:
                        headers.append((name, value))
                message = {**message, "headers": headers}
            await send(message)

        await self.app(scope, receive, _send_with_headers)


class _TrustedHostMiddleware:
    """IPv6-safe Host header validation middleware to block DNS rebinding."""

    def __init__(self, app: ASGIApp, *, allowed_hosts: Sequence[str]) -> None:
        self.app = app
        self.allowed_hosts = tuple(allowed_hosts)
        self.allow_any = "*" in self.allowed_hosts

    async def __call__(self, scope: Scope, receive: Receive, send: Send) -> None:
        if self.allow_any or scope["type"] not in ("http", "websocket"):
            await self.app(scope, receive, send)
            return
        raw_host = ""
        for k, v in scope.get("headers", ()):
            if k.lower() == b"host":
                raw_host = v.decode("latin-1").strip()
                break
        hostname, _ = _extract_hostname_and_port(raw_host) if raw_host else (None, None)
        if hostname is None or not any(
            _host_matches_pattern(hostname, pat) for pat in self.allowed_hosts
        ):
            response = JSONResponse({"error": "Invalid host header."}, status_code=400)
            await response(scope, receive, send)
            return
        await self.app(scope, receive, send)


def _build_middleware(
    allowed_hosts: Sequence[str] | None = None,
    extra_middleware: Sequence[Middleware] = (),
) -> list[Middleware]:
    middleware: list[Middleware] = [Middleware(_SecurityHeadersMiddleware)]
    if allowed_hosts:
        middleware.append(
            Middleware(_TrustedHostMiddleware, allowed_hosts=list(allowed_hosts))
        )
    middleware.extend(extra_middleware)
    return middleware


def _get_inspector(request: Request) -> GooigiInspector:
    inspector: GooigiInspector = request.app.state.inspector
    return inspector


def _check_access_allowed(
    request: Request,
    *,
    action_label: str = "request",
) -> JSONResponse | None:
    """Enforce read-only mode, same-origin ``Origin``, and ``X-Gooigi-Request`` header."""
    if getattr(request.app.state, "read_only", False):
        return JSONResponse(
            {"error": "Gooigi UI is running in read-only mode."},
            status_code=403,
        )

    origin = request.headers.get("origin")
    host = (request.headers.get("host") or "").strip()
    if origin is not None:
        stripped = origin.strip()
        if not stripped or stripped.lower() == "null" or not host:
            return JSONResponse(
                {"error": f"Cross-origin {action_label} rejected."},
                status_code=403,
            )
        parsed = urlparse(stripped)
        origin_scheme = parsed.scheme.lower()
        if origin_scheme not in ("http", "https") or not parsed.netloc:
            return JSONResponse(
                {"error": f"Cross-origin {action_label} rejected."},
                status_code=403,
            )
        orig_host, orig_port = _extract_hostname_and_port(
            parsed.netloc, default_scheme=origin_scheme
        )
        req_scheme = (
            request.headers.get("x-forwarded-proto", "")
            .split(",", 1)[0]
            .strip()
            .lower()
            or request.url.scheme
            or origin_scheme
        )
        req_host, req_port = _extract_hostname_and_port(host, default_scheme=req_scheme)
        if (
            orig_host is None
            or req_host is None
            or orig_host != req_host
            or orig_port != req_port
        ):
            return JSONResponse(
                {"error": f"Cross-origin {action_label} rejected."},
                status_code=403,
            )

    if not request.headers.get("x-gooigi-request", "").strip():
        return JSONResponse(
            {"error": "Missing required X-Gooigi-Request header."},
            status_code=403,
        )
    return None


def _rpc_error_response(err: RPCError) -> JSONResponse:
    _logger.warning("Temporal RPC error in UI request: %s", err)
    status_name = getattr(err.status, "name", "ERROR")
    return JSONResponse(
        {"error": f"Temporal backend error ({status_name})."},
        status_code=502,
    )


def _workflow_id_from_request(request: Request) -> str | None:
    wf_id = request.query_params.get("workflow_id")
    if wf_id is None:
        return None
    return wf_id.strip() or None


def _optional_str_field(body: Mapping[str, Any], key: str) -> str | None:
    val = body.get(key)
    if val is None:
        return None
    if not isinstance(val, str):
        raise ValueError(f"'{key}' must be a string.")
    return val


async def _handle_workflow_error(
    err: Exception, *, entity: str, workflow_id: str
) -> JSONResponse:
    if is_not_found_error(err):
        return JSONResponse(
            {"error": f"{entity} {workflow_id!r} not found."},
            status_code=404,
        )
    if isinstance(err, PermissionError):
        return JSONResponse({"error": str(err)}, status_code=403)
    if isinstance(err, ValueError):
        return JSONResponse({"error": str(err)}, status_code=400)
    if isinstance(err, WorkflowAlreadyStartedError):
        return JSONResponse({"error": str(err)}, status_code=409)
    if isinstance(err, RPCError):
        return _rpc_error_response(err)
    raise err


async def _index(request: Request) -> Response:
    html: str = request.app.state.index_html
    return HTMLResponse(html)


async def _health(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    return JSONResponse(
        {
            "status": "ok",
            "namespace": inspector.client.namespace,
            "version": __version__,
            "read_only": bool(getattr(request.app.state, "read_only", False)),
        }
    )


async def _ready(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    try:
        ok = await inspector.check_readiness()
    except Exception as err:
        _logger.warning("Readiness check failed: %s", err)
        return JSONResponse(
            {
                "status": "unavailable",
                "namespace": inspector.client.namespace,
                "error": "Temporal backend unreachable.",
            },
            status_code=503,
        )
    if not ok:
        return JSONResponse(
            {
                "status": "unavailable",
                "namespace": inspector.client.namespace,
                "error": "Temporal backend reported unhealthy.",
            },
            status_code=503,
        )
    return JSONResponse(
        {
            "status": "ready",
            "namespace": inspector.client.namespace,
            "version": __version__,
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
    next_page_token = request.query_params.get("next_page_token") or None
    try:
        runs, out_token = await inspector.list_runs_page(
            limit=limit, status=status, next_page_token=next_page_token
        )
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except RPCError as err:
        return _rpc_error_response(err)

    return JSONResponse({"runs": runs, "next_page_token": out_token})


async def _get_run(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    workflow_id = _workflow_id_from_request(request)
    if not workflow_id:
        return JSONResponse({"error": "Missing 'workflow_id'."}, status_code=400)
    run_id = request.query_params.get("run_id") or None
    raw_verbose = (request.query_params.get("verbose") or "").strip().lower()
    verbose = raw_verbose in {"1", "true", "yes"}
    try:
        detail = await inspector.get_run_detail(
            workflow_id, run_id=run_id, verbose=verbose
        )
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Workflow", workflow_id=workflow_id
        )
    return JSONResponse(detail)


async def _cancel_run(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    workflow_id = _workflow_id_from_request(request)
    if not workflow_id:
        return JSONResponse({"error": "Missing 'workflow_id'."}, status_code=400)
    run_id = request.query_params.get("run_id") or None
    try:
        await inspector.cancel_run(workflow_id, run_id=run_id)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Workflow", workflow_id=workflow_id
        )
    _logger.info("UI audit: cancel_run workflow_id=%s run_id=%s", workflow_id, run_id)
    return JSONResponse({"status": "cancel_requested", "workflow_id": workflow_id})


async def _list_resources(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    try:
        managers = await inspector.list_resources()
    except RPCError as err:
        return _rpc_error_response(err)
    return JSONResponse({"managers": managers})


async def _read_json_body(
    request: Request, *, allow_empty: bool = False
) -> tuple[Any, JSONResponse | None]:
    """Read and parse a size-bounded JSON request body (streaming-safe)."""
    content_length = request.headers.get("content-length")
    if content_length is not None:
        try:
            if int(content_length) > _MAX_JSON_BODY_BYTES:
                return None, JSONResponse(
                    {"error": "Request body exceeds maximum allowed size (1 MiB)."},
                    status_code=413,
                )
        except ValueError:
            return None, JSONResponse(
                {"error": "Invalid Content-Length header."}, status_code=400
            )
    chunks: list[bytes] = []
    total_bytes = 0
    async for chunk in request.stream():
        if not chunk:
            continue
        total_bytes += len(chunk)
        if total_bytes > _MAX_JSON_BODY_BYTES:
            return None, JSONResponse(
                {"error": "Request body exceeds maximum allowed size (1 MiB)."},
                status_code=413,
            )
        chunks.append(chunk)
    raw_body = b"".join(chunks)
    if not raw_body.strip():
        if allow_empty:
            return {}, None
        return None, JSONResponse(
            {"error": "Invalid JSON request body."}, status_code=400
        )
    try:
        return json.loads(raw_body), None
    except (json.JSONDecodeError, ValueError):
        return None, JSONResponse(
            {"error": "Invalid JSON request body."}, status_code=400
        )


async def _update_capacity(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    workflow_id = _workflow_id_from_request(request)
    if not workflow_id:
        return JSONResponse({"error": "Missing 'workflow_id'."}, status_code=400)
    body, body_err = await _read_json_body(request)
    if body_err is not None:
        return body_err

    if not isinstance(body, dict) or not isinstance(body.get("capacity"), dict):
        return JSONResponse(
            {"error": "Expected JSON object with a 'capacity' mapping."},
            status_code=400,
        )

    remove_raw = body.get("remove")
    if remove_raw is not None and (
        not isinstance(remove_raw, list)
        or not all(isinstance(x, str) and x for x in remove_raw)
    ):
        return JSONResponse(
            {"error": "'remove' must be a list of non-empty resource names."},
            status_code=400,
        )

    try:
        await inspector.update_resource_capacity(
            workflow_id, body["capacity"], remove=remove_raw
        )
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Resource manager", workflow_id=workflow_id
        )
    _logger.info(
        "UI audit: update_capacity workflow_id=%s capacity=%s remove=%s",
        workflow_id,
        body["capacity"],
        remove_raw,
    )
    return JSONResponse({"status": "updated", "workflow_id": workflow_id})


async def _rerun_run(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    workflow_id = _workflow_id_from_request(request)
    if not workflow_id:
        return JSONResponse({"error": "Missing 'workflow_id'."}, status_code=400)
    run_id = request.query_params.get("run_id") or None

    parsed, body_err = await _read_json_body(request, allow_empty=True)
    if body_err is not None:
        return body_err
    if not isinstance(parsed, dict):
        return JSONResponse({"error": "Expected JSON object body."}, status_code=400)
    body: dict[str, Any] = parsed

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

    force = body.get("force")
    if force is not None and not isinstance(force, bool):
        return JSONResponse({"error": "'force' must be a boolean."}, status_code=400)

    force_upstream = body.get("force_upstream")
    if force_upstream is not None and not isinstance(force_upstream, bool):
        return JSONResponse(
            {"error": "'force_upstream' must be a boolean."}, status_code=400
        )

    try:
        task_queue_override = _optional_str_field(body, "task_queue")
        rm_override = _optional_str_field(body, "resource_manager_id")
        result = await inspector.rerun_run(
            workflow_id,
            run_id=run_id,
            params_override=params_override,
            task_queue_override=task_queue_override,
            resource_manager_id_override=rm_override,
            max_attempts_override=max_attempts,
            force_override=force,
            force_upstream_override=force_upstream,
        )
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Workflow", workflow_id=workflow_id
        )
    _logger.info(
        "UI audit: rerun_run source=%s new=%s", workflow_id, result.get("workflow_id")
    )
    return JSONResponse(result, status_code=201)


async def _trigger_run(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked

    inspector = _get_inspector(request)
    body, body_err = await _read_json_body(request)
    if body_err is not None:
        return body_err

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

    fail_on_err = body.get("fail_workflow_on_task_error", True)
    if not isinstance(fail_on_err, bool):
        return JSONResponse(
            {"error": "'fail_workflow_on_task_error' must be a boolean."},
            status_code=400,
        )

    force = body.get("force", False)
    if not isinstance(force, bool):
        return JSONResponse({"error": "'force' must be a boolean."}, status_code=400)

    force_upstream = body.get("force_upstream", False)
    if not isinstance(force_upstream, bool):
        return JSONResponse(
            {"error": "'force_upstream' must be a boolean."}, status_code=400
        )

    try:
        task_queue = _optional_str_field(body, "task_queue") or "default"
        rm_id = _optional_str_field(body, "resource_manager_id")
        wf_id = _optional_str_field(body, "workflow_id")
        result = await inspector.trigger_run(
            task=body["task"],
            params=params,
            task_queue=task_queue,
            resource_manager_id=rm_id,
            workflow_id=wf_id,
            max_attempts=max_attempts,
            fail_workflow_on_task_error=fail_on_err,
            config_override=config_override,
            force=force,
            force_upstream=force_upstream,
        )
    except PermissionError as err:
        return JSONResponse({"error": str(err)}, status_code=403)
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except WorkflowAlreadyStartedError as err:
        return JSONResponse({"error": str(err)}, status_code=409)
    except RPCError as err:
        return _rpc_error_response(err)

    _logger.info(
        "UI audit: trigger_run task=%s workflow_id=%s",
        body["task"],
        result.get("workflow_id"),
    )
    return JSONResponse(result, status_code=201)


async def _inspect_task(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="inspect request")
    if blocked is not None:
        return blocked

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


async def _list_backfills(request: Request) -> JSONResponse:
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
        backfills = await inspector.list_backfills(limit=limit, status=status)
    except ValueError as err:
        return JSONResponse({"error": str(err)}, status_code=400)
    except RPCError as err:
        return _rpc_error_response(err)
    return JSONResponse({"backfills": backfills})


async def _get_backfill(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    workflow_id = _workflow_id_from_request(request)
    if not workflow_id:
        return JSONResponse({"error": "Missing 'workflow_id'."}, status_code=400)
    run_id = request.query_params.get("run_id") or None
    try:
        detail = await inspector.get_backfill_detail(workflow_id, run_id=run_id)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Backfill", workflow_id=workflow_id
        )
    return JSONResponse(detail)


async def _cancel_backfill(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked
    inspector = _get_inspector(request)
    workflow_id = _workflow_id_from_request(request)
    if not workflow_id:
        return JSONResponse({"error": "Missing 'workflow_id'."}, status_code=400)
    run_id = request.query_params.get("run_id") or None
    try:
        await inspector.cancel_backfill(workflow_id, run_id=run_id)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Backfill", workflow_id=workflow_id
        )
    _logger.info("UI audit: cancel_backfill workflow_id=%s", workflow_id)
    return JSONResponse({"status": "cancel_requested", "workflow_id": workflow_id})


async def _list_schedules(request: Request) -> JSONResponse:
    inspector = _get_inspector(request)
    raw_limit = request.query_params.get("limit", "100")
    try:
        limit = max(1, min(int(raw_limit), 500))
    except ValueError:
        return JSONResponse(
            {"error": f"Invalid limit {raw_limit!r}; expected an integer."},
            status_code=400,
        )
    try:
        schedules = await inspector.list_schedules(limit=limit)
    except RPCError as err:
        return _rpc_error_response(err)
    return JSONResponse({"schedules": schedules})


def _schedule_id_from_request(request: Request) -> str | None:
    sid = request.query_params.get("schedule_id")
    if sid is None:
        return None
    return sid.strip() or None


async def _pause_schedule(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked
    inspector = _get_inspector(request)
    schedule_id = _schedule_id_from_request(request)
    if not schedule_id:
        return JSONResponse({"error": "Missing 'schedule_id'."}, status_code=400)
    parsed, body_err = await _read_json_body(request, allow_empty=True)
    if body_err is not None:
        return body_err
    if not isinstance(parsed, Mapping):
        return JSONResponse({"error": "Expected JSON object body."}, status_code=400)
    try:
        note = _optional_str_field(parsed, "note")
        await inspector.pause_schedule(schedule_id, note=note)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Schedule", workflow_id=schedule_id
        )
    _logger.info("UI audit: pause_schedule schedule_id=%s", schedule_id)
    return JSONResponse({"status": "paused", "schedule_id": schedule_id})


async def _unpause_schedule(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked
    inspector = _get_inspector(request)
    schedule_id = _schedule_id_from_request(request)
    if not schedule_id:
        return JSONResponse({"error": "Missing 'schedule_id'."}, status_code=400)
    parsed, body_err = await _read_json_body(request, allow_empty=True)
    if body_err is not None:
        return body_err
    if not isinstance(parsed, Mapping):
        return JSONResponse({"error": "Expected JSON object body."}, status_code=400)
    try:
        note = _optional_str_field(parsed, "note")
        await inspector.unpause_schedule(schedule_id, note=note)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Schedule", workflow_id=schedule_id
        )
    _logger.info("UI audit: unpause_schedule schedule_id=%s", schedule_id)
    return JSONResponse({"status": "unpaused", "schedule_id": schedule_id})


async def _trigger_schedule(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked
    inspector = _get_inspector(request)
    schedule_id = _schedule_id_from_request(request)
    if not schedule_id:
        return JSONResponse({"error": "Missing 'schedule_id'."}, status_code=400)
    try:
        await inspector.trigger_schedule(schedule_id)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Schedule", workflow_id=schedule_id
        )
    _logger.info("UI audit: trigger_schedule schedule_id=%s", schedule_id)
    return JSONResponse({"status": "triggered", "schedule_id": schedule_id})


async def _delete_schedule(request: Request) -> JSONResponse:
    blocked = _check_access_allowed(request, action_label="POST request")
    if blocked is not None:
        return blocked
    inspector = _get_inspector(request)
    schedule_id = _schedule_id_from_request(request)
    if not schedule_id:
        return JSONResponse({"error": "Missing 'schedule_id'."}, status_code=400)
    try:
        await inspector.delete_schedule(schedule_id)
    except Exception as err:
        return await _handle_workflow_error(
            err, entity="Schedule", workflow_id=schedule_id
        )
    _logger.info("UI audit: delete_schedule schedule_id=%s", schedule_id)
    return JSONResponse({"status": "deleted", "schedule_id": schedule_id})


def _routes() -> list[Route | Mount]:
    static_files = StaticFiles(directory=str(_static_dir()))
    return [
        Route("/", _index, methods=["GET"]),
        Mount("/static", app=static_files, name="static"),
        Route("/api/health", _health, methods=["GET"]),
        Route("/api/ready", _ready, methods=["GET"]),
        Route("/api/tasks/inspect", _inspect_task, methods=["GET"]),
        Route("/api/runs", _list_runs, methods=["GET"]),
        Route("/api/runs/trigger", _trigger_run, methods=["POST"]),
        Route("/api/runs/detail", _get_run, methods=["GET"]),
        Route("/api/runs/cancel", _cancel_run, methods=["POST"]),
        Route("/api/runs/rerun", _rerun_run, methods=["POST"]),
        Route("/api/backfills", _list_backfills, methods=["GET"]),
        Route("/api/backfills/detail", _get_backfill, methods=["GET"]),
        Route("/api/backfills/cancel", _cancel_backfill, methods=["POST"]),
        Route("/api/schedules", _list_schedules, methods=["GET"]),
        Route("/api/schedules/pause", _pause_schedule, methods=["POST"]),
        Route("/api/schedules/unpause", _unpause_schedule, methods=["POST"]),
        Route("/api/schedules/trigger", _trigger_schedule, methods=["POST"]),
        Route("/api/schedules/delete", _delete_schedule, methods=["POST"]),
        Route("/api/resources", _list_resources, methods=["GET"]),
        Route("/api/resources/capacity", _update_capacity, methods=["POST"]),
    ]


def _init_app_state(
    app: Starlette,
    client: Client,
    *,
    target_host: str,
    read_only: bool,
    allowed_modules: tuple[str, ...] | None,
    allow_cwd_import: bool = True,
) -> None:
    app.state.inspector = GooigiInspector(
        client,
        allowed_modules=allowed_modules,
        allow_cwd_import=allow_cwd_import and not read_only,
    )
    app.state.target_host = target_host
    app.state.read_only = read_only
    app.state.allowed_modules = allowed_modules
    app.state.index_html = _load_index_html()


def create_ui_app(
    client: Client,
    *,
    target_host: str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    middleware: Sequence[Middleware] = (),
) -> Starlette:
    """Create a Starlette ASGI app backed by an existing Temporal `Client`."""
    allowed = tuple(allowed_modules) if allowed_modules is not None else None
    app = Starlette(
        routes=_routes(),
        middleware=_build_middleware(allowed_hosts, extra_middleware=middleware),
    )
    _init_app_state(
        app,
        client,
        target_host=target_host or "local",
        read_only=read_only,
        allowed_modules=allowed,
    )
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
    data_converter: DataConverter | str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
    allow_cwd_import: bool = True,
    middleware: Sequence[Middleware] = (),
) -> Starlette:
    """Create a Starlette ASGI app that connects to Temporal during lifespan startup.

    For production ASGI safety, when neither `read_only=True` nor
    `allowed_modules` is provided, module imports are denied by default
    (`allowed_modules=()`) unless `unsafe_allow_all_modules=True` is passed.
    """
    if allowed_modules is not None:
        allowed: tuple[str, ...] | None = tuple(allowed_modules)
    elif read_only or unsafe_allow_all_modules:
        allowed = None
    else:
        _logger.warning(
            "create_ui_app_from_config() called without read_only=True or "
            "allowed_modules; defaulting to deny-all module imports. Pass "
            "allowed_modules=[...] or unsafe_allow_all_modules=True to enable "
            "task inspection and triggering."
        )
        allowed = ()
    resolved_dc = (
        load_data_converter(data_converter)
        if isinstance(data_converter, str)
        else data_converter
    )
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
            data_converter=resolved_dc,
            prometheus_bind_address="",
        )
        _init_app_state(
            app,
            client,
            target_host=resolved_host,
            read_only=read_only,
            allowed_modules=allowed,
            allow_cwd_import=allow_cwd_import,
        )
        yield

    return Starlette(
        routes=_routes(),
        middleware=_build_middleware(allowed_hosts, extra_middleware=middleware),
        lifespan=lifespan,
    )


@contextlib.asynccontextmanager
async def running_ui_server(
    client: Client,
    *,
    host: str = "127.0.0.1",
    port: int = 8082,
    target_host: str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
) -> AsyncIterator[str]:
    """Run the UI server in the current asyncio loop as an async context manager."""
    validate_ui_bind(
        host,
        read_only=read_only,
        allowed_modules=allowed_modules,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
    )
    trusted_hosts = _resolve_trusted_hosts(
        host,
        allowed_hosts=allowed_hosts,
        read_only=read_only,
        allowed_modules=allowed_modules,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
    )
    app = create_ui_app(
        client,
        target_host=target_host,
        read_only=read_only,
        allowed_modules=allowed_modules,
        allowed_hosts=trusted_hosts,
    )
    config = uvicorn.Config(app, host=host, port=port, log_level="warning")
    server = uvicorn.Server(config)
    # Prevent embedded Uvicorn from overriding the host process's signal handlers.
    server_any: Any = server
    if hasattr(server_any, "install_signal_handlers"):
        server_any.install_signal_handlers = lambda: None
    if hasattr(server_any, "capture_signals"):
        server_any.capture_signals = contextlib.nullcontext
    task = asyncio.create_task(server.serve())
    while not server.started and not task.done():
        await asyncio.sleep(0.05)
    if task.done():
        exc = task.exception()
        if exc is not None:
            raise exc
        raise RuntimeError(
            f"Gooigi UI server exited before listening on {host}:{port}."
        )
    bound_port = port
    if port == 0 and getattr(server, "servers", None):
        for srv in server.servers:
            if srv.sockets:
                bound_port = int(srv.sockets[0].getsockname()[1])
                break
    url = _format_http_url(host, bound_port)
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
    data_converter: DataConverter | str | None = None,
    host: str = "127.0.0.1",
    port: int = 8082,
    open_browser: bool = False,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
    allow_cwd_import: bool = True,
    root_path: str = "",
) -> None:
    """Start the standalone Gooigi Web UI server."""
    validate_ui_bind(
        host,
        read_only=read_only,
        allowed_modules=allowed_modules,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
    )
    trusted_hosts = _resolve_trusted_hosts(
        host,
        allowed_hosts=allowed_hosts,
        read_only=read_only,
        allowed_modules=allowed_modules,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
    )
    app = create_ui_app_from_config(
        target_host=target_host,
        namespace=namespace,
        api_key=api_key,
        tls=tls,
        tls_client_cert=tls_client_cert,
        tls_client_key=tls_client_key,
        tls_server_root_ca=tls_server_root_ca,
        data_converter=data_converter,
        read_only=read_only,
        allowed_modules=allowed_modules,
        allowed_hosts=trusted_hosts,
        unsafe_allow_all_modules=(
            unsafe_allow_all_modules
            or (host in _LOCAL_BIND_HOSTS and allowed_modules is None)
        ),
        allow_cwd_import=allow_cwd_import,
    )
    resolved_host = (
        target_host or os.environ.get("TEMPORAL_ADDRESS") or "localhost:7233"
    )
    resolved_ns = namespace or os.environ.get("TEMPORAL_NAMESPACE") or "default"
    url = _format_http_url(host, port)
    print(f"Gooigi UI running at {url}")
    print(f"Connected to Temporal at {resolved_host} (namespace: {resolved_ns})")
    if open_browser:
        webbrowser.open(url)
    uvicorn.run(app, host=host, port=port, log_level="warning", root_path=root_path)
