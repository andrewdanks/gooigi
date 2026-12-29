"""Optional Web UI for inspecting Gooigi DAGs, live progress, and resources.

Install with:

```bash
pip install "gooigi[ui]"
```
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from starlette.applications import Starlette
    from starlette.middleware import Middleware
    from temporalio.client import Client, TLSConfig
    from temporalio.converter import DataConverter

_MISSING_UI_MSG = (
    "Gooigi UI requires the optional 'ui' dependencies. "
    "Install them with: pip install 'gooigi[ui]' (or `uv sync --extra ui`)."
)


def _import_app_module() -> Any:
    try:
        from gooigi.ui import app as ui_app
    except ImportError as err:
        raise ImportError(_MISSING_UI_MSG) from err
    return ui_app


def create_ui_app(
    client: Client,
    *,
    target_host: str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    middleware: Sequence[Middleware] = (),
) -> Starlette:
    """Create the Gooigi Starlette ASGI application backed by an existing `Client`.

    Args:
        client: Connected Temporal `Client`.
        target_host: Display label for the connected Temporal server.
        read_only: If `True`, disable mutating endpoints (cancel, rerun,
            trigger, resource capacity updates, schedule mutations, and task
            inspection).
        allowed_modules: Optional module prefix allowlist restricting local
            imports in `/api/tasks/inspect`, `/api/runs/trigger`, and
            `/api/runs/rerun`.
        allowed_hosts: Optional HTTP `Host` header allowlist for DNS rebinding
            protection.
        middleware: Optional sequence of Starlette `Middleware` (e.g., auth or
            audit middleware) added to the ASGI app.

    Returns:
        A configured `starlette.applications.Starlette` ASGI application.
    """
    ui_app = _import_app_module()
    app: Starlette = ui_app.create_ui_app(
        client,
        target_host=target_host,
        read_only=read_only,
        allowed_modules=allowed_modules,
        allowed_hosts=allowed_hosts,
        middleware=middleware,
    )
    return app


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
    """Launch the standalone Gooigi Web UI server (blocking via Uvicorn)."""
    ui_app = _import_app_module()
    ui_app.run_ui_server(
        target_host=target_host,
        namespace=namespace,
        api_key=api_key,
        tls=tls,
        tls_client_cert=tls_client_cert,
        tls_client_key=tls_client_key,
        tls_server_root_ca=tls_server_root_ca,
        data_converter=data_converter,
        host=host,
        port=port,
        open_browser=open_browser,
        read_only=read_only,
        allowed_modules=allowed_modules,
        allowed_hosts=allowed_hosts,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
        allow_cwd_import=allow_cwd_import,
        root_path=root_path,
    )


def running_ui_server(
    client: Client,
    *,
    host: str = "127.0.0.1",
    port: int = 8082,
    target_host: str | None = None,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
) -> AbstractAsyncContextManager[str]:
    """Run the Gooigi UI server in the active asyncio event loop.

    Use as `async with running_ui_server(client) as url:` in local scripts or
    integration tests. Yields the bound HTTP server URL string.

    Args:
        client: Connected Temporal `Client`.
        host: Interface to bind to (default `"127.0.0.1"`).
        port: Port to bind to (default `8082`).
        target_host: Display label for the Temporal connection.
        read_only: Disable all mutating UI endpoints.
        allowed_modules: Module prefix allowlist for task inspection/triggering.
        allowed_hosts: Allowed HTTP `Host` headers for DNS rebinding protection.
        unsafe_allow_all_modules: Explicitly permit binding to a non-loopback
            `host` without `read_only=True` or `allowed_modules`.

    Returns:
        An async context manager yielding the server URL string.
    """
    ui_app = _import_app_module()
    ctx: AbstractAsyncContextManager[str] = ui_app.running_ui_server(
        client,
        host=host,
        port=port,
        target_host=target_host,
        read_only=read_only,
        allowed_modules=allowed_modules,
        allowed_hosts=allowed_hosts,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
    )
    return ctx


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
    """Create a Starlette ASGI app that connects to Temporal during lifespan startup."""
    ui_app = _import_app_module()
    app: Starlette = ui_app.create_ui_app_from_config(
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
        allowed_hosts=allowed_hosts,
        unsafe_allow_all_modules=unsafe_allow_all_modules,
        allow_cwd_import=allow_cwd_import,
        middleware=middleware,
    )
    return app


__all__ = [
    "create_ui_app",
    "create_ui_app_from_config",
    "run_ui_server",
    "running_ui_server",
]
