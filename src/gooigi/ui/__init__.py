"""Optional Web UI for inspecting Gooigi DAGs, live progress, and resources.

Install with::

    pip install "gooigi[ui]"
"""

from __future__ import annotations

from collections.abc import Sequence
from pathlib import Path
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from starlette.applications import Starlette
    from temporalio.client import Client, TLSConfig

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
    """Create the Gooigi Starlette ASGI application."""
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
    host: str = "127.0.0.1",
    port: int = 8082,
    open_browser: bool = False,
    read_only: bool = False,
    allowed_modules: Sequence[str] | None = None,
    allowed_hosts: Sequence[str] | None = None,
    unsafe_allow_all_modules: bool = False,
) -> None:
    """Launch the standalone Gooigi Web UI server."""
    ui_app = _import_app_module()
    ui_app.run_ui_server(
        target_host=target_host,
        namespace=namespace,
        api_key=api_key,
        tls=tls,
        tls_client_cert=tls_client_cert,
        tls_client_key=tls_client_key,
        tls_server_root_ca=tls_server_root_ca,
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
    """Run the Gooigi UI server in the active asyncio event loop."""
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


__all__ = ["create_ui_app", "run_ui_server", "running_ui_server"]
