"""Optional Web UI for inspecting Temporal-Luigi DAGs, live progress, and resources.

Install with::

    pip install "temporal-luigi[ui]"
"""

from __future__ import annotations

from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from contextlib import AbstractAsyncContextManager

    from starlette.applications import Starlette
    from temporalio.client import Client

_MISSING_UI_MSG = (
    "Temporal-Luigi UI requires the optional 'ui' dependencies. "
    "Install them with: pip install 'temporal-luigi[ui]' (or `uv sync --extra ui`)."
)


def _import_app_module() -> Any:
    try:
        from temporal_luigi.ui import app as ui_app
    except ImportError as err:
        raise ImportError(_MISSING_UI_MSG) from err
    return ui_app


def create_ui_app(client: Client, *, target_host: str | None = None) -> Starlette:
    """Create the Temporal-Luigi Starlette ASGI application."""
    ui_app = _import_app_module()
    app: Starlette = ui_app.create_ui_app(client, target_host=target_host)
    return app


def run_ui_server(
    *,
    target_host: str = "localhost:7233",
    namespace: str = "default",
    host: str = "127.0.0.1",
    port: int = 8082,
    open_browser: bool = False,
) -> None:
    """Launch the standalone Temporal-Luigi Web UI server."""
    ui_app = _import_app_module()
    ui_app.run_ui_server(
        target_host=target_host,
        namespace=namespace,
        host=host,
        port=port,
        open_browser=open_browser,
    )


def running_ui_server(
    client: Client,
    *,
    host: str = "127.0.0.1",
    port: int = 8082,
    target_host: str | None = None,
) -> AbstractAsyncContextManager[str]:
    """Run the Temporal-Luigi UI server in the active asyncio event loop."""
    ui_app = _import_app_module()
    ctx: AbstractAsyncContextManager[str] = ui_app.running_ui_server(
        client, host=host, port=port, target_host=target_host
    )
    return ctx


__all__ = ["create_ui_app", "run_ui_server", "running_ui_server"]
