"""The page of webapp_nuki, at /app/nuki/ (docs/archive/PLAN_api-v2_COMPLETE.md, T7 on; PLAN_v2-switchover.md).

``app.py`` calls ``create_app(server)`` once on its Flask server. Callbacks are registered
with ``app.callback`` on this instance only (see callbacks.py), never with the global
``dash.callback``: Dash copies global callbacks into the first app that sets itself up.

The old URLs under /app/nuki/v2/ (the page was served there until the switch-over) answer 301
to the new ones (add_legacy_redirects).

The package is imported as ``v2`` (app/ is the module root: WORKDIR /app in the image, /app on
sys.path in the unit tests). Its modules import each other relatively, so their names
(layout, callbacks, texts) cannot collide with top-level modules of app/.

Static files: app/v2/assets/ (Bootstrap 5.3.8 CSS, vendored, style.css, and profile.js,
the date tooltip of the profile's day slider), served by this
Dash app only, under /app/nuki/assets/. plotly.js and the Dash renderer
come from the installed packages (serve_locally): the page loads nothing from a third-party
server.

One API client per process (``create_app`` makes it from the settings unless one is given):
its constructor only sets plain attributes and a lock, so it is safe with gunicorn --preload.
"""
from pathlib import Path

from dash import Dash
from flask import abort, redirect, send_from_directory

from . import api_client, callbacks, layout, texts

URL_PREFIX = "/app/nuki/"
OLD_PREFIX = "/app/nuki/v2/"      # served the page before the switch-over; redirects only
ASSETS = Path(__file__).resolve().parent / "assets"
REVIEW_URL = URL_PREFIX + "v0p1-review/"
V3_URL = URL_PREFIX + "v3/"         # the v3 page (app/v3/), linked from the banner
REVIEW_DIR = Path(__file__).resolve().parent / "v0p1_review"
REVIEW_FILES = ("index.html", "data.json", "plotly.min.js")   # exactly what is served


def add_review_page(server):
    """Serve the static review page of the V0.1 corrections (app/v2/v0p1_review/, see its
    README.txt) on ``server``: REVIEW_URL -> index.html, REVIEW_URL<file> for the files in
    REVIEW_FILES only (404 for anything else). The path without the trailing slash redirects
    (relative Location, so it is right behind a TLS-terminating proxy), so the page's relative
    URLs (plotly.min.js, data.json) resolve. Not under assets/: Dash would load every .js
    there into the V2 page."""
    def review_index():
        return send_from_directory(REVIEW_DIR, "index.html")

    def review_file(name):
        if name not in REVIEW_FILES:
            abort(404)
        return send_from_directory(REVIEW_DIR, name)

    server.add_url_rule(REVIEW_URL, "v0p1_review_index", review_index)
    server.add_url_rule(REVIEW_URL.rstrip("/"), "v0p1_review_redirect",
                        lambda: redirect(REVIEW_URL, 301))
    server.add_url_rule(REVIEW_URL + "<path:name>", "v0p1_review_file", review_file)


def add_legacy_redirects(server):
    """301 from the old /app/nuki/v2/ URLs: the page (with and without the slash) and the
    review page with its files go to the same place under URL_PREFIX; any other path under
    /app/nuki/v2/ goes to the page, except Dash-internal paths (``_dash-*``, ``_reload-hash``,
    ``_favicon.ico``, ``assets/``), which nothing links to any more. Flask rules, so they
    take precedence over Dash's catch-all route, which is a different (less specific) rule."""
    old_review = OLD_PREFIX + "v0p1-review/"

    def to_page():
        return redirect(URL_PREFIX, 301)

    def to_review(name=""):
        return redirect(REVIEW_URL + name, 301)

    def to_page_catch_all(name):
        if name.startswith(("_dash-", "_reload-hash", "_favicon", "assets/")):
            abort(404)
        return redirect(URL_PREFIX, 301)

    server.add_url_rule(OLD_PREFIX.rstrip("/"), "legacy_v2_page_noslash", to_page)
    server.add_url_rule(OLD_PREFIX, "legacy_v2_page", to_page)
    server.add_url_rule(old_review.rstrip("/"), "legacy_v2_review_noslash", to_review)
    server.add_url_rule(old_review, "legacy_v2_review", to_review)
    server.add_url_rule(old_review + "<path:name>", "legacy_v2_review_file", to_review)
    server.add_url_rule(OLD_PREFIX + "<path:name>", "legacy_v2_other", to_page_catch_all)


def create_app(server, client: api_client.Client | None = None) -> Dash:
    """The phase 2 Dash app on the given Flask server, under URL_PREFIX. ``client``: the API
    client (default: one from config.settings)."""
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
        serve_locally=True,
        meta_tags=[{"name": "viewport", "content": "width=device-width, initial-scale=1"}],
    )
    add_review_page(server)
    add_legacy_redirects(server)
    dash_app.layout = layout.build(REVIEW_URL, V3_URL)
    callbacks.register(dash_app, client)
    return dash_app
