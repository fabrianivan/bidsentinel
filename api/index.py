"""Vercel entrypoint: the MCP tool server and the dashboard as one Python function (ASGI `app`).

    /mcp   the agent's tools: stateless MCP over streamable HTTP, JSON responses (mcp_server.py)
    /      the dashboard and its /api/... endpoints (dashboard/app.py, create_app())

vercel.json routes every path to this function before Vercel looks for a static file, so the
uploaded source files are never served as they are; the app still sees the original path.
Neither part needs an ASGI lifespan or a background thread.
"""

from __future__ import annotations

import importlib.util
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
for _p in (ROOT / "dashboard", ROOT):  # ROOT ends up first: mcp_server, kafka_config, lightning, ...
    if str(_p) not in sys.path:
        sys.path.insert(0, str(_p))

from starlette.applications import Starlette  # noqa: E402
from starlette.routing import Mount  # noqa: E402

import mcp_server  # noqa: E402

DASHBOARD_MODULE = "bidsentinel_dashboard"


def load_dashboard():
    """dashboard/app.py under its own module name: importing it as `app` would clash with this
    module's `app` attribute and with the name the runtime gives this file."""
    if DASHBOARD_MODULE in sys.modules:
        return sys.modules[DASHBOARD_MODULE]
    spec = importlib.util.spec_from_file_location(DASHBOARD_MODULE, ROOT / "dashboard" / "app.py")
    module = importlib.util.module_from_spec(spec)
    sys.modules[DASHBOARD_MODULE] = module
    try:
        spec.loader.exec_module(module)
    except BaseException:
        del sys.modules[DASHBOARD_MODULE]
        raise
    return module


app = Starlette(routes=[
    *mcp_server.http_routes("/mcp"),  # Mount("/mcp") plus the exact /mcp path, without a redirect
    Mount("/", app=load_dashboard().create_app()),
])
