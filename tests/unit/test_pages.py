"""Unit tests of the page (app/v2/) at /app/nuki/ on the Flask server of app/app.py and of the
301 redirects from the old /app/nuki/v2/ URLs, with Flask's test client (no gunicorn, no API
call: the layout requests no data). Each test's docstring is its name in the test output
("unit: pages: <docstring>")."""
import json
import re
import unittest

import support  # noqa: F401  (puts /app on sys.path)

from dash import _callback

import app  # noqa: E402
import v2  # noqa: E402
from v2 import texts  # noqa: E402


def dash_config(body):
    m = re.search(r'<script id="_dash-config" type="application/json">(.*?)</script>', body, re.S)
    return json.loads(m.group(1)) if m else {}


def components(node):
    """All components of a Dash layout JSON (as served by _dash-layout), depth first."""
    if isinstance(node, list):
        for item in node:
            yield from components(item)
    elif isinstance(node, dict):
        if "props" in node:
            yield node
            yield from components(node["props"].get("children"))
        else:
            for value in node.values():
                yield from components(value)


def layout_ids(dash_app):
    return {c.id for c in dash_app.layout._traverse() if getattr(c, "id", None)}


def callback_ids(dash_app):
    """Component ids of the outputs, inputs and states of the app's callbacks."""
    ids = set()
    for key, cb in dash_app.callback_map.items():
        for part in key.strip(".").split("..."):
            ids.add(part.rsplit(".", 1)[0])
        ids.update(d["id"] for d in cb.get("inputs", []) + cb.get("state", []))
    return ids


class PagesTest(unittest.TestCase):
    def setUp(self):
        self.client = app.server.test_client()

    def get(self, path):
        r = self.client.get(path)
        return r.status_code, r.get_data(as_text=True)

    def test_page(self):
        """GET /app/nuki/ answers 200 with the Dash page (v2 layout ids, H1, badge), no classic link"""
        status, body = self.get("/app/nuki/")
        self.assertEqual(status, 200, body[:300])
        self.assertEqual(dash_config(body).get("requests_pathname_prefix"), "/app/nuki/")
        status, body = self.get("/app/nuki/_dash-layout")
        self.assertEqual(status, 200, body[:300])
        tree = list(components(json.loads(body)))
        ids = {c["props"].get("id") for c in tree}
        for cid in ("url", "masts", "mast", "logger", "period", "data-graph", "profile-graph",
                    "download-card"):
            self.assertIn(cid, ids)
        self.assertNotIn("classic-link", ids)
        self.assertEqual([c["props"]["children"] for c in tree if c.get("type") == "H1"], [texts.TITLE])
        self.assertIn("Badge", [c.get("type") for c in tree])

    def test_page_text_without_classic(self):
        """the page's texts mention no classic page"""
        for name in dir(texts):
            value = getattr(texts, name)
            if isinstance(value, str):
                self.assertNotIn("classic", value.lower(), name)

    def test_healthcheck_path(self):
        """the Docker healthcheck path /app/nuki/ answers 200"""
        self.assertEqual(self.get("/app/nuki/")[0], 200)

    def test_dash_callback_endpoint(self):
        """Dash answers under /app/nuki/: _dash-dependencies lists the callbacks, _dash-update-component is routed (not the redirect catch-all)"""
        r = self.client.get("/app/nuki/_dash-dependencies")
        self.assertEqual(r.status_code, 200)
        self.assertTrue(r.get_json())
        # a valid callback body (as the browser sends it) for tick_download_loggers: no API call
        payload = {
            "output": "..download-loggers.options...download-loggers.value...download-all.value..",
            "outputs": [{"id": "download-loggers", "property": "options"},
                        {"id": "download-loggers", "property": "value"},
                        {"id": "download-all", "property": "value"}],
            "inputs": [{"id": "masts", "property": "data", "value": []},
                       {"id": "download-all", "property": "value", "value": False},
                       {"id": "download-loggers", "property": "value", "value": []}],
            "changedPropIds": ["masts.data"],
            "state": [{"id": "mast", "property": "value", "value": "NUKI-SIS-M6"}],
        }
        r = self.client.post("/app/nuki/_dash-update-component", json=payload)
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:500])
        self.assertEqual(set(r.get_json()["response"]), {"download-loggers", "download-all"})

    def test_app_on_server(self):
        """the Dash app is on app.server, under /app/nuki/"""
        self.assertIs(app.v2_app.server, app.server)
        self.assertEqual(v2.URL_PREFIX, "/app/nuki/")
        self.assertEqual(v2.REVIEW_URL, "/app/nuki/v0p1-review/")

    def test_callbacks(self):
        """the callbacks are on the app only (no global dash.callback) and every id they use is in the layout"""
        self.assertEqual(self.get("/app/nuki/")[0], 200)   # Dash copies global callbacks on the first request
        self.assertEqual(_callback.GLOBAL_CALLBACK_MAP, {})
        self.assertEqual(_callback.GLOBAL_CALLBACK_LIST, [])
        self.assertLessEqual(callback_ids(app.v2_app), layout_ids(app.v2_app))
        # (the v2 profile is drawn by a clientside callback: no Python function, T16)
        self.assertEqual({cb["callback"].__module__ for cb in app.v2_app.callback_map.values()
                          if "callback" in cb}, {"v2.callbacks"})

    def test_no_global_callback_decorator(self):
        """app.py and app/v2/ register callbacks with app.callback, never the global dash.callback"""
        files = [support.APP_DIR / "app.py"] + sorted((support.APP_DIR / "v2").glob("*.py"))
        pattern = re.compile(r"^\s*@(dash\.)?callback\b|^\s*from dash import .*\bcallback\b", re.M)
        for path in files:
            self.assertIsNone(pattern.search(path.read_text(encoding="utf-8")), path)


class RedirectTest(unittest.TestCase):
    """The old /app/nuki/v2/ URLs answer 301; the Flask rules win over Dash's catch-all."""

    def setUp(self):
        self.client = app.server.test_client()

    def assertMoved(self, path, target):
        r = self.client.get(path)
        self.assertEqual(r.status_code, 301, path)
        self.assertEqual(r.headers["Location"], target, path)

    def test_page(self):
        """/app/nuki/v2 and /app/nuki/v2/ answer 301 to /app/nuki/"""
        self.assertMoved("/app/nuki/v2", "/app/nuki/")
        self.assertMoved("/app/nuki/v2/", "/app/nuki/")

    def test_review(self):
        """/app/nuki/v2/v0p1-review (with and without slash) and its files answer 301 to the same path under /app/nuki/"""
        self.assertMoved("/app/nuki/v2/v0p1-review", "/app/nuki/v0p1-review/")
        self.assertMoved("/app/nuki/v2/v0p1-review/", "/app/nuki/v0p1-review/")
        for name in ("data.json", "plotly.min.js", "index.html"):
            self.assertMoved("/app/nuki/v2/v0p1-review/" + name, "/app/nuki/v0p1-review/" + name)

    def test_other_paths(self):
        """any other /app/nuki/v2/... path answers 301 to /app/nuki/, except Dash-internal ones (404)"""
        self.assertMoved("/app/nuki/v2/whatever", "/app/nuki/")
        self.assertMoved("/app/nuki/v2/a/b", "/app/nuki/")
        for path in ("_dash-layout", "_dash-dependencies", "assets/style.css"):
            self.assertEqual(self.client.get("/app/nuki/v2/" + path).status_code, 404, path)

    def test_redirects_are_not_followed_to_old_page(self):
        """following the redirects ends at 200 pages (the Dash page, the review page's data)"""
        self.assertEqual(self.client.get("/app/nuki/v2/", follow_redirects=True).status_code, 200)
        r = self.client.get("/app/nuki/v2/v0p1-review/data.json", follow_redirects=True)
        self.assertEqual(r.status_code, 200)
        self.assertEqual(r.content_type.split(";")[0], "application/json")

    def test_new_review_path(self):
        """/app/nuki/v0p1-review/ serves index.html, data.json and plotly.min.js; other names give 404"""
        r = self.client.get("/app/nuki/v0p1-review/")
        self.assertEqual((r.status_code, r.content_type.split(";")[0]), (200, "text/html"))
        self.assertEqual(self.client.get("/app/nuki/v0p1-review/data.json").status_code, 200)
        self.assertEqual(self.client.get("/app/nuki/v0p1-review/plotly.min.js").status_code, 200)
        self.assertEqual(self.client.get("/app/nuki/v0p1-review/README.txt").status_code, 404)
        r = self.client.get("/app/nuki/v0p1-review")
        self.assertEqual(r.status_code, 301)
        self.assertTrue(r.headers["Location"].endswith("/app/nuki/v0p1-review/"))


if __name__ == "__main__":
    unittest.main()
