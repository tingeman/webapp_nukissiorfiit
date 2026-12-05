"""The v3 page (installation tabs, modular plot cards), under construction, at /app/nuki/v3/:
see docs/archive/PLAN_v3-layout_COMPLETE.md. It is developed next to the current page (app/v2/, at
/app/nuki/), which it doesn't change and which doesn't link to it.

``app.py`` calls ``create_app(server, client)`` once, after ``v2.create_app``, on the same
Flask server and with the same api_client.Client (one metadata cache and one parallel cap per
process). It is a second Dash app with its own prefix (``URL_PREFIX``), layout and callbacks,
so its component ids never clash with v2's. Callbacks are registered with ``app.callback`` on
this instance only (see v2/__init__.py on the global ``dash.callback``).

Routing: Dash adds the rules /app/nuki/v3/, /app/nuki/v3/_dash-* and /app/nuki/v3/<path:path>.
Werkzeug ranks rules with more static parts first, so these win over the v2 app's catch-all
/app/nuki/<path:path>. /app/nuki/v3 without the slash would match only v2's catch-all (and
serve the v2 page); a Flask rule redirects it to /app/nuki/v3/ (``add_slash_redirect``).
nginx's ``location /app/nuki/`` (dtu_sus_web_server) covers the subpath: no deployment change.

Static files: app/v3/assets/ (v3.css: the tabs and placeholder cards) is served by this app
under /app/nuki/v3/assets/. Bootstrap and the page style are v2's files, served by the v2 app
under /app/nuki/assets/, linked here as same-origin stylesheets (``V2_STYLESHEETS``, before
the v3 assets), so the vendored Bootstrap exists once. The same for v2's assets/profile.js
(``v2_scripts``, an external script of this app): the profile card's clientside drawing
(``dash_clientside.nuki.profile``) and the day slider's tooltip (``dccFunctions.nukiDay``).
plotly.js and the Dash renderer come from the installed packages (serve_locally): nothing is
loaded from a third-party server.

Page layout: the controls of the v2 page (mast, logger, period, Daily / Full), below them one
tab per installation of the station (tabs.py maps the installation kind to its cards), a
"Recording devices" tab (device picker, health sensors, sensors without an installation), and
the station download below the tabs. The time series cards have a "Compare with..." picker
(cards/compare.py) that adds a linked row of other series of the station.

Package structure: plots/ (pure figure builders, no data access), cards/ (one module per card;
cards/data.py loads a tab's data once for all its cards, cards/compare.py the comparison),
tabs.py (kind -> cards), layout.py (ids), callbacks.py (data flow), texts.py (wording).
"""
from __future__ import annotations

from pathlib import Path

from dash import Dash
from flask import redirect

import v2
from v2 import api_client

from . import callbacks, layout, texts

URL_PREFIX = "/app/nuki/v3/"
ASSETS = Path(__file__).resolve().parent / "assets"


def v2_stylesheets() -> list:
    """The v2 page's Bootstrap and style.css, as the v2 app serves them (with Dash's ?m=
    cache buster: the file's modification time)."""
    out = []
    for name in ("bootstrap.min.css", "style.css"):
        path = v2.ASSETS / name
        out.append(f"{v2.URL_PREFIX}assets/{name}?m={int(path.stat().st_mtime)}")
    return out


def v2_scripts() -> list:
    """v2's assets/profile.js, as the v2 app serves it (with the ?m= cache buster)."""
    path = v2.ASSETS / "profile.js"
    return [f"{v2.URL_PREFIX}assets/profile.js?m={int(path.stat().st_mtime)}"]


def add_slash_redirect(server):
    """/app/nuki/v3 -> 301 /app/nuki/v3/ (without it, v2's catch-all serves the v2 page)."""
    server.add_url_rule(URL_PREFIX.rstrip("/"), "v3_page_noslash", lambda: redirect(URL_PREFIX, 301))


def create_app(server, client: api_client.Client | None = None) -> Dash:
    """The v3 Dash app on the given Flask server, under URL_PREFIX. ``client``: the API client
    (default: one from config.settings; app.py passes v2's)."""
    if client is None:
        import config       # app/config.py (top-level module); reads the env file at import
        client = api_client.Client.from_settings(config.settings)
    dash_app = Dash(
        __name__,
        server=server,
        title=texts.PAGE_TITLE,
        update_title=None,
        requests_pathname_prefix=URL_PREFIX,
        routes_pathname_prefix=URL_PREFIX,
        assets_folder=str(ASSETS),
        external_stylesheets=v2_stylesheets(),
        external_scripts=v2_scripts(),
        serve_locally=True,
        meta_tags=[
            {"name": "viewport", "content": "width=device-width, initial-scale=1"},
            # under construction: keep it out of search engines until it replaces v2
            {"name": "robots", "content": "noindex, nofollow"},
        ],
    )
    add_slash_redirect(server)
    dash_app.layout = layout.build(v2.URL_PREFIX)
    callbacks.register(dash_app, client, URL_PREFIX)
    return dash_app
