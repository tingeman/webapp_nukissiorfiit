"""Unit tests of the v3 page skeleton (app/v3/; docs/archive/PLAN_v3-layout_COMPLETE.md, T3): the page at
/app/nuki/v3/ on the production Flask server next to the v2 page (routing: the v2 catch-all
does not shadow it, the v2 URLs and redirects are unchanged), its layout (banner, controls,
tabs, the station-level placeholder card), and its callbacks driven over HTTP with Flask's
test client against the stub monitoring_db API: the mast's station model, the installation
tabs of Mast 9 in order, disabled tabs for a single logger, lazy tab content with placeholder
cards, the per-tab stores. The fixture data is described in tests/fixtures/make_fixtures.py.
Each test's docstring is its name in the test output ("unit: v3_page: <docstring>")."""
import json
import re
import unittest
from unittest import mock

from dash import _callback
from flask import Flask

from support import APP_DIR, ApiTestCase, ManualThreads, config

import app  # noqa: E402  (the production server)
import v2  # noqa: E402
import v3  # noqa: E402
from v2 import api_client  # noqa: E402
from v2.api_client import Client  # noqa: E402
from v3 import callbacks, tabs, texts  # noqa: E402
from v3.cards import data, trumpet  # noqa: E402

M9 = "NUKI-SIS-M9"
MAST_M9 = "NUKI-SIS-M9-MAST"
TEKBOX_M9 = "deveui:feedbeefcafe0001"          # device 20, borehole SIS2024-03 and the mast
CAMPBELL_M9 = "serial:NUKI-SIS-M9:12215"       # device 30, borehole SIS2026-02 and the mast
ALL_M9 = "all:" + M9
M9_TABS = ["SIS2024-03 · Borehole", "SIS2026-02 · Borehole", f"{MAST_M9} · Mast", texts.TAB_DEVICES]


def dash_config(body):
    m = re.search(r'<script id="_dash-config" type="application/json">(.*?)</script>', body, re.S)
    return json.loads(m.group(1)) if m else {}


def components(node):
    """All components of a Dash layout JSON, depth first."""
    if isinstance(node, list):
        for item in node:
            yield from components(item)
    elif isinstance(node, dict):
        if "props" in node:
            yield node
            for value in node["props"].values():
                yield from components(value)
        else:
            for value in node.values():
                yield from components(value)


def text_of(node) -> str:
    if isinstance(node, str):
        return node
    if isinstance(node, list):
        return " ".join(text_of(n) for n in node)
    if isinstance(node, dict):
        return text_of(node.get("props", {}).get("children"))
    return ""


def ids_of(node) -> list:
    return [c["props"].get("id") for c in components(node) if c["props"].get("id") is not None]


# ---- the page on the production server: routing, assets ------------------------------------------

class RoutingTest(unittest.TestCase):
    def setUp(self):
        self.http = app.server.test_client()

    def get(self, path):
        r = self.http.get(path)
        return r.status_code, r.get_data(as_text=True)

    def test_page(self):
        """GET /app/nuki/v3/ answers 200 with the v3 Dash page (its prefix, title)"""
        status, body = self.get("/app/nuki/v3/")
        self.assertEqual(status, 200, body[:300])
        self.assertEqual(dash_config(body).get("requests_pathname_prefix"), "/app/nuki/v3/")
        self.assertIn(f"<title>{texts.PAGE_TITLE}</title>", body)
        self.assertEqual(v3.URL_PREFIX, "/app/nuki/v3/")
        self.assertIs(app.v3_app.server, app.server)

    def test_noindex(self):
        """the page under construction asks search engines not to index it; v2 doesn't"""
        status, body = self.get("/app/nuki/v3/")
        self.assertEqual(status, 200, body[:300])
        self.assertIn('<meta name="robots" content="noindex, nofollow">', body)
        status, body = self.get("/app/nuki/")
        self.assertEqual(status, 200)
        self.assertNotIn('name="robots"', body)

    def test_v2_banner(self):
        """the v2 page has the same under-construction banner, above the intro, linking to the v3 layout"""
        status, body = self.get("/app/nuki/_dash-layout")
        self.assertEqual(status, 200, body[:300])
        tree = json.loads(body)
        by_id = {c["props"].get("id") if isinstance(c["props"].get("id"), str) else None: c
                 for c in components(tree)}
        self.assertIn(texts.BANNER, text_of(by_id["banner"]))
        self.assertIn("Try the V3 layout.", text_of(by_id["banner"]))
        self.assertEqual(by_id["banner-link"]["props"]["href"], "/app/nuki/v3/")
        ids = ids_of(tree)
        self.assertLess(ids.index("banner"), ids.index("mast"))

    def test_layout(self):
        """the v3 layout has the banner (link to the V2 layout at /app/nuki/), v2's controls, the tabs, the tab content and the download placeholder below"""
        status, body = self.get("/app/nuki/v3/_dash-layout")
        self.assertEqual(status, 200, body[:300])
        tree = json.loads(body)
        ids = ids_of(tree)
        for cid in ("url", "masts", "model", "tab-stores", "banner", "masts-message", "mast", "logger",
                    "period", "resolution", "tabs", "tabs-note", "tab-content", "station-cards"):
            self.assertIn(cid, ids)
        by_id = {c["props"].get("id") if isinstance(c["props"].get("id"), str) else None: c
                 for c in components(tree)}
        self.assertIn(texts.BANNER, text_of(by_id["banner"]))
        self.assertIn("Try the V2 layout.", text_of(by_id["banner"]))
        self.assertEqual(by_id["banner-link"]["props"]["href"], "/app/nuki/")
        self.assertEqual(by_id["tabs"]["type"], "Tabs")
        # the order: controls, then the tabs, then the station cards
        order = [i for i in ids if i in ("mast", "tabs", "station-cards")]
        self.assertEqual(order, ["mast", "tabs", "station-cards"])
        self.assertIn({"card": "download", "scope": tabs.STATION}, ids)
        self.assertIn(texts.CARD_TITLES["download"], text_of(by_id["station-cards"]))

    def test_tab_content_spinner(self):
        """the spinner around the tab content reacts to building the content only (target_components), not to the loads, picks and zooms inside it, which would blank the whole tab"""
        status, body = self.get("/app/nuki/v3/_dash-layout")
        self.assertEqual(status, 200, body[:300])
        loadings = [c for c in components(json.loads(body)) if c["type"] == "Loading"
                    and "tab-content" in ids_of(c["props"].get("children"))]
        self.assertEqual(len(loadings), 1)
        self.assertEqual(loadings[0]["props"].get("target_components"), {"tab-content": "children"})

    def test_v2_unchanged(self):
        """/app/nuki/ is still the v2 page; /app/nuki/v0p1-review/ is served; /app/nuki/v2/... still redirect"""
        status, body = self.get("/app/nuki/")
        self.assertEqual(status, 200)
        self.assertEqual(dash_config(body).get("requests_pathname_prefix"), "/app/nuki/")
        status, body = self.get("/app/nuki/_dash-layout")
        self.assertEqual(status, 200)
        ids = ids_of(json.loads(body))
        self.assertIn("data-graph", ids)
        self.assertNotIn("tabs", ids)
        self.assertEqual(self.get("/app/nuki/v0p1-review/")[0], 200)
        for path, target in (("/app/nuki/v2", "/app/nuki/"), ("/app/nuki/v2/", "/app/nuki/"),
                             ("/app/nuki/v2/v0p1-review/", "/app/nuki/v0p1-review/"),
                             ("/app/nuki/v2/whatever", "/app/nuki/")):
            r = self.http.get(path)
            self.assertEqual((r.status_code, r.headers.get("Location")), (301, target), path)

    def test_v2_catch_all_does_not_shadow_v3(self):
        """the v2 catch-all /app/nuki/<path> does not shadow /app/nuki/v3/: its page, _dash-layout, _dash-dependencies and _dash-update-component are v3's"""
        status, body = self.get("/app/nuki/v3/_dash-layout")
        self.assertEqual(status, 200)
        self.assertIn("tabs", ids_of(json.loads(body)))
        r = self.http.get("/app/nuki/v3/_dash-dependencies")
        self.assertEqual(r.status_code, 200)
        outputs = " ".join(d["output"] for d in r.get_json())
        self.assertIn("tabs.children", outputs)
        self.assertNotIn("data-graph", outputs)
        # set_tabs without a model: no API call
        key = next(k for k in app.v3_app.callback_map if "tabs.children" in k)
        payload = {
            "output": key,
            "outputs": [{"id": i, "property": p} for i, p in (o.rsplit(".", 1) for o in key.strip(".").split("..."))],
            "inputs": [{"id": "model", "property": "data", "value": None},
                       {"id": "logger", "property": "value", "value": None}],
            "changedPropIds": ["model.data"],
            "state": [{"id": "tabs", "property": "value", "value": None}],
        }
        r = self.http.post("/app/nuki/v3/_dash-update-component", json=payload)
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:500])
        self.assertEqual(r.get_json()["response"]["tabs"]["children"], [])
        # any other path under /app/nuki/v3/ is the v3 page (Dash's catch-all of v3)
        status, body = self.get("/app/nuki/v3/whatever")
        self.assertEqual(status, 200)
        self.assertEqual(dash_config(body).get("requests_pathname_prefix"), "/app/nuki/v3/")

    def test_no_slash_redirect(self):
        """/app/nuki/v3 (no slash) answers 301 to /app/nuki/v3/, not with the v2 page"""
        r = self.http.get("/app/nuki/v3")
        self.assertEqual((r.status_code, r.headers.get("Location")), (301, "/app/nuki/v3/"))

    def test_assets(self):
        """the v3 page links v2's Bootstrap and style.css (same origin) and its own v3.css, all served; no CDN"""
        status, body = self.get("/app/nuki/v3/")
        for href in ("/app/nuki/assets/bootstrap.min.css", "/app/nuki/assets/style.css",
                     "/app/nuki/v3/assets/v3.css"):
            m = re.search(rf'href="({re.escape(href)}(\?m=[0-9.]+)?)"', body)
            self.assertIsNotNone(m, href)
            self.assertEqual(self.http.get(m.group(1)).status_code, 200, href)
        self.assertLess(body.index("/app/nuki/assets/bootstrap.min.css"), body.index("/app/nuki/v3/assets/v3.css"))
        external = re.findall(r'(?:src|href)\s*=\s*"((?:https?:)?//[^"]*)"', body, re.I)
        self.assertEqual(external, [])
        # as the v2 test: the raw config (Dash's dash_version_url, used only by the dev tools UI,
        # which is off, is there with escaped slashes)
        m = re.search(r'<script id="_dash-config" type="application/json">(.*?)</script>', body, re.S)
        self.assertNotRegex(m.group(1), r"https?://")
        self.assertTrue(app.v3_app.config.serve_locally)

    def test_callbacks_on_app_only(self):
        """the v3 callbacks are on the v3 app only (no global dash.callback, none in v2's map) and their string ids are in the layout"""
        self.assertEqual(self.get("/app/nuki/v3/")[0], 200)
        self.assertEqual(_callback.GLOBAL_CALLBACK_MAP, {})
        self.assertEqual(_callback.GLOBAL_CALLBACK_LIST, [])
        layout_ids = {c.id for c in app.v3_app.layout._traverse() if isinstance(getattr(c, "id", None), str)}
        used = set()
        for key, cb in app.v3_app.callback_map.items():
            for part in key.strip(".").split("..."):
                if not part.startswith("{"):        # dict ids (cards, tab stores): pattern-matching
                    used.add(re.sub(r"@[0-9a-f]+$", "", part).rsplit(".", 1)[0])
            used.update(d["id"] for d in cb.get("inputs", []) + cb.get("state", []) if isinstance(d["id"], str) and not d["id"].startswith("{"))
        self.assertLessEqual(used, layout_ids)
        v3_modules = {cb["callback"].__module__ for cb in app.v3_app.callback_map.values() if "callback" in cb}
        self.assertIn("v3.callbacks", v3_modules)
        self.assertTrue(all(m.startswith("v3.") for m in v3_modules), v3_modules)
        self.assertEqual({cb["callback"].__module__ for cb in app.v2_app.callback_map.values() if "callback" in cb},
                         {"v2.callbacks"})

    def test_no_global_callback_decorator(self):
        """app/v3/ registers callbacks with app.callback, never the global dash.callback"""
        pattern = re.compile(r"^\s*@(dash\.)?callback\b|^\s*from dash import .*\bcallback\b", re.M)
        for path in sorted((APP_DIR / "v3").rglob("*.py")):
            self.assertIsNone(pattern.search(path.read_text(encoding="utf-8")), path)

    def test_shared_client(self):
        """app.py makes one API client and gives it to both pages"""
        self.assertIsInstance(app.client, Client)

        def client_of(dash_app):
            fn = next(cb["callback"] for k, cb in dash_app.callback_map.items()
                      if k.startswith("..masts.data...mast.options"))
            fn = getattr(fn, "__wrapped__", fn)
            cells = dict(zip(fn.__code__.co_freevars, (c.cell_contents for c in fn.__closure__ or ())))
            return cells.get("client")

        self.assertIs(client_of(app.v2_app), app.client)
        self.assertIs(client_of(app.v3_app), app.client)


# ---- callbacks against the stub API --------------------------------------------------------------

class V3PageCase(ApiTestCase):
    """A fresh v3 Dash app on its own Flask server per test, with a client on the stub."""

    def setUp(self):
        super().setUp()
        self.set_settings(backend_api_daily_chunk_years=3)
        self.client = Client.from_settings(config.settings, start_thread=ManualThreads())
        self.dash = v3.create_app(Flask("v3test"), client=self.client)
        self.http = self.dash.server.test_client()

    def call(self, outputs, inputs, state=(), changed=None):
        """POST one callback, as the browser: outputs [(id, prop)], inputs/state [(id, prop,
        value)]. Returns {id: {prop: value}} (empty when the callback changed nothing)."""
        wanted = [f"{i}.{p}" for i, p in outputs]
        key = next(k for k in self.dash.callback_map
                   if [re.sub(r"@[0-9a-f]+$", "", o) for o in k.strip(".").split("...")] == wanted)
        props = [o.rsplit(".", 1) for o in key.strip(".").split("...")]
        outs = [{"id": i, "property": p} for i, p in props]
        payload = {
            "output": key,
            "outputs": outs if len(outs) > 1 else outs[0],     # one output: a dict, as the browser sends it
            "inputs": [{"id": i, "property": p, "value": v} for i, p, v in inputs],
            "changedPropIds": [changed or f"{inputs[0][0]}.{inputs[0][1]}"],
            "state": [{"id": i, "property": p, "value": v} for i, p, v in state],
        }
        r = self.http.post(v3.URL_PREFIX + "_dash-update-component", json=payload)
        if r.status_code == 204:
            return {}
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:500])
        return r.get_json()["response"]

    def masts(self):
        return self.call([("masts", "data"), ("mast", "options"), ("mast", "value"), ("masts-message", "children")],
                         [("url", "pathname", v3.URL_PREFIX)])["masts"]["data"]

    def fill(self, mast, masts):
        return self.call([("masts", "data"), ("model", "data"), ("logger", "options"), ("logger", "value"),
                          ("masts-message", "children")], [("mast", "value", mast)], state=[("masts", "data", masts)])

    def model(self, mast=M9):
        return self.fill(mast, self.masts())["model"]["data"]

    def set_tabs(self, model, logger, current=None):
        return self.call([("tabs", "children"), ("tabs", "value"), ("tabs-note", "children")],
                         [("model", "data", model), ("logger", "value", logger)],
                         state=[("tabs", "value", current)])

    def show(self, scope, model, logger, start="2024-10-14", end="2026-09-23", resolution="daily"):
        return self.call([("tab-content", "children")],
                         [("tabs", "value", scope), ("tab-stores-rev", "data", (model or {}).get("station")),
                          ("logger", "value", logger), ("period", "start_date", start),
                          ("period", "end_date", end), ("resolution", "value", resolution)],
                         state=[("model", "data", model)], changed="tabs.value")["tab-content"]["children"]

    def measurement_requests(self):
        return [p for path, p in self.server.requests if "/measurements/" in path]


class ControlsTest(V3PageCase):
    def test_masts_and_mast(self):
        """page load: the mast list; Mast 9: its loggers, "All loggers" chosen, the station model in the store"""
        masts = self.masts()
        self.assertIn(M9, [m["name"] for m in masts])
        r = self.fill(M9, masts)
        self.assertEqual(r["logger"]["value"], ALL_M9)
        self.assertEqual([o["value"] for o in r["logger"]["options"]], [TEKBOX_M9, CAMPBELL_M9, ALL_M9])
        model = r["model"]["data"]
        self.assertEqual(model["station"], M9)
        self.assertEqual([i["identifier"] for i in model["installations"]], ["SIS2024-03", "SIS2026-02", MAST_M9])
        self.assertIsNone(r["masts-message"]["children"])
        self.assertEqual(self.measurement_requests(), [])

    def test_model_from_cached_metadata(self):
        """the station model costs no extra request: one v2 metadata request for the mast's loggers and its model"""
        self.model()
        self.assertEqual(len(self.api_requests("v2/metadata")), 1)

    def test_period(self):
        """the logger sets the period picker as on the v2 page (All loggers: the union of the loggers' periods)"""
        masts = self.fill(M9, self.masts())["masts"]["data"]
        r = self.call([("period", "min_date_allowed"), ("period", "max_date_allowed"), ("period", "start_date"),
                       ("period", "end_date"), ("period", "initial_visible_month")],
                      [("logger", "value", ALL_M9)], state=[("masts", "data", masts)])
        self.assertEqual(r["period"]["start_date"], "2024-10-14")
        self.assertEqual(r["period"]["end_date"], "2026-09-23")

    def test_default_logger(self):
        """the default logger: All loggers with 2 or more, else the one logger, else none"""
        two = {"name": "M", "loggers": [{"value": "a"}, {"value": "b"}]}
        self.assertEqual(callbacks.default_logger_value(two), "all:M")
        self.assertEqual(callbacks.default_logger_value({"name": "M", "loggers": [{"value": "a"}]}), "a")
        self.assertIsNone(callbacks.default_logger_value({"name": "M", "loggers": []}))

    def test_model_error(self):
        """a station model that cannot be loaded: no tabs, an alert naming the problem"""
        masts = self.masts()
        with mock.patch.object(self.client, "station_model",
                               side_effect=api_client.ApiError(v2.texts.API_INVALID, "test")):
            r = self.fill(M9, masts)
        self.assertIsNone(r["model"]["data"])
        self.assertIn(texts.MODEL_UNAVAILABLE.format(reason=v2.texts.API_INVALID), text_of(r["masts-message"]["children"]))
        self.assertEqual(r["logger"]["value"], ALL_M9)


class TabsTest(V3PageCase):
    def test_m9_tabs(self):
        """Mast 9 with All loggers: tabs SIS2024-03, SIS2026-02, the mast, Recording devices; none disabled; the first is active"""
        r = self.set_tabs(self.model(), ALL_M9)
        children = r["tabs"]["children"]
        self.assertEqual([c["props"]["label"] for c in children], M9_TABS)
        self.assertEqual([c["props"]["value"] for c in children], ["SIS2024-03", "SIS2026-02", MAST_M9, tabs.DEVICES])
        self.assertEqual([c["props"]["disabled"] for c in children], [False] * 4)
        self.assertEqual(r["tabs"]["value"], "SIS2024-03")
        self.assertIsNone(r["tabs-note"]["children"])

    def test_single_logger_disables(self):
        """a single logger disables the tabs of installations it never recorded, with a note; the active tab moves to an enabled one"""
        model = self.model()
        r = self.set_tabs(model, CAMPBELL_M9, current="SIS2024-03")
        self.assertEqual([c["props"]["disabled"] for c in r["tabs"]["children"]], [True, False, False, False])
        self.assertEqual(r["tabs"]["value"], "SIS2026-02")
        self.assertEqual(r["tabs-note"]["children"], texts.TABS_DISABLED)
        r = self.set_tabs(model, TEKBOX_M9, current=MAST_M9)
        self.assertEqual([c["props"]["disabled"] for c in r["tabs"]["children"]], [False, True, False, False])
        self.assertEqual(r["tabs"]["value"], MAST_M9)       # kept: still enabled

    def test_no_model(self):
        """without a station model: no tabs, no active tab, the content says to choose a mast"""
        r = self.set_tabs(None, None)
        self.assertEqual((r["tabs"]["children"], r["tabs"]["value"]), ([], None))
        self.assertEqual(self.show(None, None, None), texts.TABS_EMPTY)

    def test_stores(self):
        """one empty data store, key store and load store per tab, with the dict ids {"card": "tab-store" / "tab-key" / "tab-load", "scope": ...}; a borehole tab also the trumpet's four ("trumpet-store" / "trumpet-key" / "trumpet-load" / "trumpet-view")"""
        r = self.call([("tab-stores", "children"), ("tab-stores-rev", "data")], [("model", "data", self.model())])
        stores = r["tab-stores"]["children"]
        tab = (tabs.store_id, tabs.key_id, data.load_id)
        bh = tab + (trumpet.store_id, trumpet.key_id, trumpet.load_id, trumpet.view_id)
        self.assertEqual([s["props"]["id"] for s in stores],
                         [f(s) for s, fs in (("SIS2024-03", bh), ("SIS2026-02", bh), (MAST_M9, tab),
                                             (tabs.DEVICES, tab)) for f in fs])
        self.assertEqual(r["tab-stores-rev"]["data"], M9)
        self.assertTrue(all(s["type"] == "Store" and s["props"].get("data") is None for s in stores))
        self.assertEqual(tabs.cache_key("SIS2024-03", ALL_M9, "2024-10-14", "2026-09-23", "daily"),
                         ["SIS2024-03", ALL_M9, "2024-10-14", "2026-09-23", "daily"])


class TabContentTest(V3PageCase):
    def cards_of(self, content):
        """The ids of the cards (their outer component: {"card", "scope"} only)."""
        return [i for i in ids_of(content) if isinstance(i, dict) and set(i) == {"card", "scope"}
                and not i["card"].startswith("tab-")]

    def test_borehole_tab(self):
        """a borehole tab: header with its decommissioning dates, the cards gt_timeseries, gt_profile, trumpet of that scope only"""
        content = self.show("SIS2024-03", self.model(), ALL_M9)
        self.assertEqual(self.cards_of(content), [{"card": n, "scope": "SIS2024-03"}
                                                  for n in ("gt_timeseries", "gt_profile", "trumpet")])
        text = text_of(content)
        self.assertIn("SIS2024-03 · Borehole", text)
        self.assertIn(texts.TAB_DECOMMISSIONED.format(start="2024-08-22", end="2026-09-01"), text)
        self.assertIn(texts.CARD_TITLES["gt_profile"], text)

    def test_mast_and_devices_tabs(self):
        """the mast tab gets the generic_lines card, Recording devices the devices card"""
        model = self.model()
        self.assertEqual(self.cards_of(self.show(MAST_M9, model, ALL_M9)), [{"card": "generic_lines", "scope": MAST_M9}])
        content = self.show(tabs.DEVICES, model, ALL_M9)
        self.assertEqual(self.cards_of(content), [{"card": "devices", "scope": tabs.DEVICES}])
        self.assertIn(texts.TAB_DEVICES, text_of(content))

    def test_disabled_tab(self):
        """the tab of an installation the selected logger never recorded: a note, no cards"""
        content = self.show("SIS2024-03", self.model(), CAMPBELL_M9)
        self.assertEqual(self.cards_of(content), [])
        self.assertIn(texts.TAB_NOT_RECORDED, text_of(content))

    def test_lazy(self):
        """lazy: only the active tab's cards are built, and the skeleton makes no measurement request"""
        model = self.model()
        content = self.show("SIS2026-02", model, ALL_M9)
        self.assertEqual({c["scope"] for c in self.cards_of(content)}, {"SIS2026-02"})
        self.set_tabs(model, ALL_M9)
        self.assertEqual(self.measurement_requests(), [])

    def test_card_rows(self):
        """a borehole tab: the time series card full width, then the profile and the trumpet in one row, side by side from xl (xs=12, xl=6), their tops aligned; the other tabs have no row"""
        content = self.show("SIS2024-03", self.model(), ALL_M9)
        tab = content["props"]["children"]
        rows = [c for c in components(content) if c.get("type") == "Row" and "nuki-v3-card-row" in
                (c["props"].get("className") or "")]
        self.assertEqual(len(rows), 1)
        row = rows[0]
        self.assertIn("align-items-start", row["props"]["className"])
        cols = row["props"]["children"]
        self.assertEqual([c["type"] for c in cols], ["Col", "Col"])
        self.assertEqual([(c["props"].get("xs"), c["props"].get("xl")) for c in cols], [(12, 6), (12, 6)])
        self.assertEqual([c["props"]["children"]["props"]["id"] for c in cols],
                         [{"card": "gt_profile", "scope": "SIS2024-03"}, {"card": "trumpet", "scope": "SIS2024-03"}])
        # the time series card: a direct child of the tab content, before the row
        direct = [c["props"].get("id") for c in tab if isinstance(c, dict)]
        self.assertIn({"card": "gt_timeseries", "scope": "SIS2024-03"}, direct)
        self.assertLess(direct.index({"card": "gt_timeseries", "scope": "SIS2024-03"}), tab.index(row))
        self.assertEqual(tabs.card_rows("X", "borehole"), [["gt_timeseries"], ["gt_profile", "trumpet"]])
        self.assertEqual(tabs.card_rows("X", "mast"), [["generic_lines"]])
        self.assertEqual(tabs.card_rows(tabs.DEVICES), [["devices"]])
        for scope in (MAST_M9, tabs.DEVICES):
            self.assertFalse([c for c in components(self.show(scope, self.model(), ALL_M9)) if c.get("type") == "Row"
                              and "nuki-v3-card-row" in (c["props"].get("className") or "")], scope)

    def test_card_rows_partial(self):
        """card_rows: a ROWS group only where its cards follow each other in the tab's cards; any other card stays full width"""
        with mock.patch.dict(tabs.CARDS, {"borehole": ["gt_profile", "gt_timeseries", "trumpet"]}):
            self.assertEqual(tabs.card_rows("X", "borehole"), [["gt_profile"], ["gt_timeseries"], ["trumpet"]])
        with mock.patch.dict(tabs.ROWS, {"mast": [("generic_lines", "gt_profile")]}), \
                mock.patch.dict(tabs.CARDS, {"mast": ["generic_lines", "gt_profile", "trumpet"]}):
            self.assertEqual(tabs.card_rows("X", "mast"), [["generic_lines", "gt_profile"], ["trumpet"]])

    def test_card_interface(self):
        """tabs: borehole -> gt_timeseries, gt_profile, trumpet; other kinds -> generic_lines; names without a module are placeholders"""
        self.assertEqual(tabs.card_names("X", "borehole"), ["gt_timeseries", "gt_profile", "trumpet"])
        self.assertEqual(tabs.card_names("X", "mast"), ["generic_lines"])
        self.assertEqual(tabs.card_names("X", "weather"), ["generic_lines"])
        self.assertEqual(tabs.card_names(tabs.DEVICES), ["devices"])
        self.assertEqual(tabs.card_names(tabs.STATION), ["download"])
        self.assertEqual(tabs.card("trumpet").NAME, "trumpet")
        self.assertEqual(tabs.kind_label("weather"), "Weather")
        self.assertEqual(len(tabs.all_card_modules()), 6)


if __name__ == "__main__":
    unittest.main()
