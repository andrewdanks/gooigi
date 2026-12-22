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
) -> Starlette:
    """Create the Gooigi Starlette ASGI application backed by an existing `Client`.

    Args:
        client: Connected Temporal `Client`.
        target_host: Display label for the connected Temporal server.
        read_only: If `True`, disable mutating endpoints (cancel, rerun,
            trigger, resource capacity updates).
        allowed_modules: Optional module prefix allowlist restricting local
            imports in `/api/tasks/inspect` and `/api/runs/trigger`.
        allowed_hosts: Optional HTTP `Host` header allowlist for DNS rebinding
            protection (`TrustedHostMiddleware`).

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
) -> None:
    """Launch the standalone Gooigi Web UI server (blocking via Uvicorn).

    Args:
        target_host: Temporal frontend `host:port` (default `$TEMPORAL_ADDRESS`
            or `"localhost:7233"`).
        namespace: Temporal namespace (default `$TEMPORAL_NAMESPACE` or `"default"`).
        api_key: Temporal Cloud API key (default `$TEMPORAL_API_KEY`).
        tls: `True`/`False` or an explicit `TLSConfig`.
        tls_client_cert: Path to client certificate PEM for mTLS.
        tls_client_key: Path to client private key PEM for mTLS.
        tls_server_root_ca: Path to server root CA PEM.
        data_converter: Optional custom Temporal `DataConverter` instance or
            `module.path:attr` import path.
        host: Interface to bind the HTTP server to (default `"127.0.0.1"`).
        port: Port to bind the HTTP server to (default `8082`).
        open_browser: If `True`, open the UI URL in the default web browser.
        read_only: Disable all mutating UI endpoints.
        allowed_modules: Module prefix allowlist for task inspection/triggering.
        allowed_hosts: Allowed HTTP `Host` headers for DNS rebinding protection.
        unsafe_allow_all_modules: Explicitly permit binding to a non-loopback
            `host` without `read_only=True` or `allowed_modules`.

    Raises:
        ValueError: If binding to a non-loopback `host` without `read_only`,
            `allowed_modules`, or `unsafe_allow_all_modules`.
        ImportError: If `gooigi[ui]` optional dependencies are not installed.
    """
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
) -> Starlette:
    """Create a Starlette ASGI app that connects to Temporal during lifespan startup.

    Suitable for mounting behind external ASGI servers such as Uvicorn,
    Hypercorn, or Gunicorn.

    Args:
        target_host: Temporal frontend `host:port` (default `$TEMPORAL_ADDRESS`
            or `"localhost:7233"`).
        namespace: Temporal namespace (default `$TEMPORAL_NAMESPACE` or `"default"`).
        api_key: Temporal Cloud API key (default `$TEMPORAL_API_KEY`).
        tls: `True`/`False` or an explicit `TLSConfig`.
        tls_client_cert: Path to client certificate PEM for mTLS.
        tls_client_key: Path to client private key PEM for mTLS.
        tls_server_root_ca: Path to server root CA PEM.
        data_converter: Optional custom Temporal `DataConverter` instance or
            `module.path:attr` import path.
        read_only: Disable all mutating UI endpoints.
        allowed_modules: Module prefix allowlist for task inspection/triggering.
        allowed_hosts: Allowed HTTP `Host` headers for DNS rebinding protection.

    Returns:
        A configured `starlette.applications.Starlette` ASGI application.
    """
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
    )
    return app


__all__ = [
    "create_ui_app",
    "create_ui_app_from_config",
    "run_ui_server",
    "running_ui_server",
]
