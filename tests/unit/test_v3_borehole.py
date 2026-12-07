"""Unit tests of the borehole tab of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T5): the shared
tab data loading (app/v3/cards/data.py: request, loader, key store, Full zoom) and the cards
gt_timeseries, gt_profile and trumpet, driven over HTTP with Flask's test client against the
stub monitoring_db API (tests/fake_api.py), as test_v3_page.py does. The clientside callbacks
(the cards drawing from the tab store) run in the browser only: here their registration and
the store parts they draw are tested. The fixture data is described in
tests/fixtures/make_fixtures.py (Mast 9: borehole SIS2024-03 recorded by the Tekbox
2024-10-14..18, SIS2026-02 by the Campbell 2026-09-19..23). Each test's docstring is its name
in the test output ("unit: v3_borehole: <docstring>")."""
import datetime as dt
import json
import time
import unittest
from unittest import mock

from dash import no_update
from flask import Flask

from support import ApiTestCase, ManualThreads, config

import v3  # noqa: E402
from v2 import api_client, texts as v2_texts  # noqa: E402
from v2.api_client import Client  # noqa: E402
from v3 import tabs, texts  # noqa: E402
from v3.cards import data, gt_profile, gt_timeseries, trumpet  # noqa: E402

from test_v3_page import ALL_M9, CAMPBELL_M9, M9, TEKBOX_M9, components, text_of  # noqa: E402

PERIOD = ("2024-10-14", "2026-09-23")       # All loggers of Mast 9
TEKBOX_DAYS = ("2024-10-14", "2024-10-18")


def sid(i) -> str:
    """Dash's string form of a component id (the keys of a callback response)."""
    return i if isinstance(i, str) else json.dumps(i, sort_keys=True, separators=(",", ":"))


class BoreholeCase(ApiTestCase):
    def setUp(self):
        super().setUp()
        self.set_settings(backend_api_daily_chunk_years=3)
        self.client = Client.from_settings(config.settings, start_thread=ManualThreads())
        self.dash = v3.create_app(Flask("v3test"), client=self.client)
        self.http = self.dash.server.test_client()
        self.key_state = {}         # scope -> the key store's data (as the browser keeps it)
        self.stores = {}            # scope -> the data store's data
        self.tab_requests = {}      # scope -> the tab's request (the request store, as shown)
        self.trumpet_keys = {}      # scope -> the trumpet key store's data
        self.trumpet_stores = {}    # scope -> the trumpet store's data
        self.trumpet_made = []      # the measurement requests (params) made by the trumpet's loader
        self.station_model = None   # the page's "model" store (set by model())

    # ---- the browser's part ----

    def post(self, name, outputs, inputs, state=()):
        """POST the server callback named ``name`` with concrete ids: outputs [(id, prop)],
        inputs/state [(id, prop, value)]. Returns the response {id string: {prop: value}}."""
        key = next(k for k, cb in self.dash.callback_map.items()
                   if getattr(cb.get("callback"), "__name__", None) == name)
        payload = {
            "output": key,
            "outputs": ([{"id": i, "property": p} for i, p in outputs] if len(outputs) > 1
                        else {"id": outputs[0][0], "property": outputs[0][1]}),   # one: a dict, as the browser
            "inputs": [{"id": i, "property": p, "value": v} for i, p, v in inputs],
            "changedPropIds": [f"{sid(inputs[0][0])}.{inputs[0][1]}"],
            "state": [{"id": i, "property": p, "value": v} for i, p, v in state],
        }
        r = self.http.post(v3.URL_PREFIX + "_dash-update-component", json=payload)
        if r.status_code == 204:
            return {}
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:800])
        return r.get_json()["response"]

    def model(self):
        masts = self.post("load_masts", [("masts", "data"), ("mast", "options"), ("mast", "value"),
                                         ("masts-message", "children")],
                          [("url", "pathname", v3.URL_PREFIX)])["masts"]["data"]
        r = self.post("fill_mast", [("masts", "data"), ("model", "data"), ("logger", "options"), ("logger", "value"),
                                    ("masts-message", "children")],
                      [("mast", "value", M9)], state=[("masts", "data", masts)])
        self.station_model = r["model"]["data"]     # the page's "model" store
        return self.station_model

    def show(self, model, scope, logger=ALL_M9, period=PERIOD, mode="daily"):
        return self.post("show_tab", [("tab-content", "children")],
                         [("tabs", "value", scope), ("tab-stores-rev", "data", M9), ("logger", "value", logger),
                          ("period", "start_date", period[0]), ("period", "end_date", period[1]),
                          ("resolution", "value", mode)],
                         state=[("model", "data", model)])["tab-content"]["children"]

    def request_of(self, content, scope):
        found = [c["props"]["data"] for c in components(content) if c["props"].get("id") == data.request_id(scope)]
        return found[0] if found else None

    def gate(self, req, scope, now_ms=None):
        """The clientside gate (data.GATE_JS, here its Python reference data.gate) for a new
        request: returns the request it passes to the loader, or None; keeps the key store's
        new data (the pending mark)."""
        go, key = data.gate(req, self.key_state.get(scope), time.time() * 1000 if now_ms is None else now_ms)
        if key is not no_update:
            self.key_state[scope] = key
        return None if go is no_update else go

    def run_loader(self, go, scope):
        """The loader's callback (Input the load store), with the key store as the browser
        holds it; keeps the stores' new data (a Patch of the key store is applied)."""
        outs = [(data.status_id(scope, p), "children") for p in ("message", "heading", "info")]
        outs += [(data.store_id(scope), "data"), (data.key_id(scope), "data")]
        r = self.post("load_tab", outs, [(data.load_id(scope), "data", go)],
                      state=[(data.key_id(scope), "data", self.key_state.get(scope))])
        store = r.get(sid(data.store_id(scope)), {}).get("data")
        if store is not None:
            self.stores[scope] = store
        key = r.get(sid(data.key_id(scope)), {}).get("data")
        if isinstance(key, dict) and "__dash_patch_update" not in key:
            self.key_state[scope] = key
        elif isinstance(key, dict):         # a Patch ("Assign" operations)
            state = self.key_state.setdefault(scope, {}) or {}
            for op in key["operations"]:
                node = state
                for k in op["location"][:-1]:
                    node = node.setdefault(k, {})
                node[op["location"][-1]] = op["params"]["value"]
            self.key_state[scope] = state
        return r

    def load(self, req, scope):
        """A new request as the browser handles it: the gate, then (if it passes) the loader.
        Returns the loader's response ({} when the gate stops the request)."""
        go = self.gate(req, scope)
        return {} if go is None else self.run_loader(go, scope)

    def open(self, model, scope, logger=ALL_M9, period=PERIOD, mode="daily"):
        """Show a tab and run its loader (as the browser does). Returns (request, response)."""
        req = self.request_of(self.show(model, scope, logger, period, mode), scope)
        self.assertIsNotNone(req)
        self.tab_requests[scope] = req
        return req, self.load(req, scope)

    # ---- the trumpet card's own load (v3/cards/trumpet.py) ----

    def _trumpet_gate(self, scope, status, go, key):
        if key is not no_update:
            self.trumpet_keys[scope] = key
        return status, (None if go is no_update else go)

    def trumpet_gate(self, scope, now_ms=None):
        """The trumpet's gate on a change of the tab store (trumpet.GATE_JS, here its Python
        reference trumpet.gate), with the tab store as it is now; keeps the trumpet key
        store's new data. Returns (status, the trumpet request it passes to the loader or None)."""
        return self._trumpet_gate(scope, *trumpet.gate(
            self.stores.get(scope), self.station_model, self.trumpet_keys.get(scope),
            time.time() * 1000 if now_ms is None else now_ms))

    def trumpet_revisit(self, scope, req, now_ms=None):
        """The trumpet's gate on a new tab content (trumpet.REVISIT_JS: Input the request
        store; Python reference trumpet.revisit). Returns (status, request or None)."""
        return self._trumpet_gate(scope, *trumpet.revisit(
            req, self.stores.get(scope), self.station_model, self.trumpet_keys.get(scope),
            time.time() * 1000 if now_ms is None else now_ms))

    def run_trumpet(self, go, scope):
        """The trumpet loader's callback (Input the trumpet load store); keeps the stores and
        the measurement requests it made (``trumpet_made``)."""
        outs = [(trumpet.store_id(scope), "data"), (trumpet.key_id(scope), "data")]
        n = len(self.server.requests)
        r = self.post("load_trumpet", outs, [(trumpet.load_id(scope), "data", go)])
        self.trumpet_made += [p for path, p in self.server.requests[n:] if "/measurements/" in path]
        store = r.get(sid(trumpet.store_id(scope)), {}).get("data")
        if store is not None:
            self.trumpet_stores[scope] = store
        key = r.get(sid(trumpet.key_id(scope)), {}).get("data")
        if key is not None:
            self.trumpet_keys[scope] = key
        return r

    def open_trumpet(self, model, scope, logger=ALL_M9, period=PERIOD, mode="daily"):
        """Show a tab as the browser does, with the trumpet: the new content's request runs the
        revisit gate (and the trumpet loader if it passes), then the tab's gate and loader;
        when the tab store changed, the trumpet's gate (and loader). Returns (request, the
        status of the last trumpet gate)."""
        req = self.request_of(self.show(model, scope, logger, period, mode), scope)
        self.assertIsNotNone(req)
        self.tab_requests[scope] = req
        status, go = self.trumpet_revisit(scope, req)
        if go is not None:
            self.run_trumpet(go, scope)
        r = self.load(req, scope)
        if sid(data.store_id(scope)) in r:
            status, go = self.trumpet_gate(scope)
            if go is not None:
                self.run_trumpet(go, scope)
        return req, status

    def trumpet_part(self, scope):
        return self.trumpet_stores[scope]["part"]

    def zoom(self, scope, relayout, view):
        cid = lambda part: {"card": gt_timeseries.NAME, "scope": scope, "part": part}  # noqa: E731
        outs = [(cid("graph"), "figure"), (cid("view"), "data")]
        outs += [(data.status_id(scope, p), "children") for p in ("message", "heading", "info")]
        outs += [(data.key_id(scope), "data")]
        return self.post("zoom_gt_timeseries", outs, [(cid("graph"), "relayoutData", relayout)],
                         state=[(cid("view"), "data", view)])

    def measurements(self, kind=None):
        return [p for path, p in self.server.requests
                if "/measurements/" in path and (kind is None or path.endswith("/" + kind))]

    def part(self, scope, card):
        return self.stores[scope]["parts"][card]


class LoadTest(BoreholeCase):
    def test_boreholes_own_data(self):
        """Mast 9: SIS2024-03 and SIS2026-02 each load their own installation (installation=), with their own ground temperatures and days"""
        model = self.model()
        self.open(model, "SIS2024-03")
        self.open(model, "SIS2026-02")
        insts = [p.get("installation") for p in self.measurements("daily")]
        self.assertEqual(sorted(set(insts)), ["SIS2024-03", "SIS2026-02"])
        self.assertTrue(all("deveui" not in p and "serial" not in p for p in self.measurements()))
        for scope, year in (("SIS2024-03", "2024"), ("SIS2026-02", "2026")):
            fig = self.part(scope, gt_timeseries.NAME)["figure"]
            xs = [x for t in fig["data"] for x in t["x"]]
            self.assertTrue(xs and all(x.startswith(year) for x in xs if x), scope)
            self.assertEqual(len(fig["data"]), 3)       # GroundTemp01..03, one line per depth
            self.assertTrue(all(t["meta"].split("|")[1] == "GroundTemperature" for t in fig["data"]))

    def test_heading_and_status(self):
        """the status: heading with the borehole, All loggers and Daily means, the info line with the requests; no alert"""
        model = self.model()
        _, r = self.open(model, "SIS2026-02")
        heading = text_of(r[sid(data.status_id("SIS2026-02", "heading"))]["children"])
        self.assertIn("Borehole SIS2026-02", heading)
        self.assertIn(v2_texts.HEADING_DAILY, heading)
        self.assertIn("All loggers", heading)
        self.assertIsNone(r[sid(data.status_id("SIS2026-02", "message"))]["children"])
        info = text_of(r[sid(data.status_id("SIS2026-02", "info"))]["children"])
        self.assertIn("request(s)", info)

    def test_single_logger(self):
        """a single logger narrows the installation request to that device (deveui) and names it in the heading"""
        model = self.model()
        _, r = self.open(model, "SIS2024-03", logger=TEKBOX_M9)
        params = self.measurements("daily")
        self.assertTrue(params)
        self.assertTrue(all(p.get("installation") == "SIS2024-03" and p.get("deveui") == "feedbeefcafe0001"
                            for p in params))
        heading = text_of(r[sid(data.status_id("SIS2024-03", "heading"))]["children"])
        self.assertNotIn("All loggers", heading)
        self.assertIn("feedbeefcafe0001", heading)

    def test_key_prevents_refetch(self):
        """switching back to a tab with the same controls makes no request: the key store matches, the data store is left alone, the status comes back"""
        model = self.model()
        _, first = self.open(model, "SIS2024-03")
        n = len(self.measurements())
        self.assertGreater(n, 0)
        self.open(model, "SIS2026-02")          # another tab: its own requests
        n2 = len(self.measurements())
        self.assertGreater(n2, n)
        _, again = self.open(model, "SIS2024-03")
        self.assertEqual(len(self.measurements()), n2)
        self.assertNotIn(sid(data.store_id("SIS2024-03")), again)       # no_update
        h = sid(data.status_id("SIS2024-03", "heading"))
        self.assertEqual(again[h]["children"], first[h]["children"])
        # another period: a new key, so a new request
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS)
        self.assertGreater(len(self.measurements()), n2)

    def test_switch_back_during_load(self):
        """switching away and back while the tab loads: the gate does not pass the same request again (the load in flight lands), so one request set only; the load clears the mark"""
        model = self.model()
        bh = "SIS2024-03"
        req = self.request_of(self.show(model, bh), bh)
        go = self.gate(req, bh)                 # the first load starts (and is still running)
        self.assertIs(go, req)
        self.assertEqual(self.key_state[bh]["pending"]["key"], data.key_text(req["key"]))
        self.open(model, "SIS2026-02")          # another tab meanwhile: its own requests
        n = len(self.measurements())
        again = self.request_of(self.show(model, bh), bh)       # back: a new tab content
        self.assertIsNone(self.gate(again, bh))                  # not passed: no second load
        self.run_loader(go, bh)                 # the load in flight lands
        bh_daily = [p for p in self.measurements("daily") if p.get("installation") == bh]
        self.assertEqual(len(bh_daily), len(api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)))
        self.assertEqual(len(self.measurements()), n + len(bh_daily))
        self.assertNotIn("pending", self.key_state[bh])
        self.assertEqual(self.stores[bh]["key"], req["key"])
        # a revisit after the load passes (the loader restores the status), unmarked
        self.assertIs(self.gate(again, bh), again)
        self.assertNotIn("pending", self.key_state[bh])
        # another period (its load starts), then back to the loaded one: the revisit's loader
        # call replaces the other load (Dash drops its answer), so it clears that mark
        other = self.request_of(self.show(model, bh, period=TEKBOX_DAYS), bh)
        self.assertIs(self.gate(other, bh), other)
        self.run_loader(self.gate(again, bh), bh)
        self.assertIsNone(self.key_state[bh]["pending"])
        self.assertIs(self.gate(other, bh), other)      # the other period loads when asked again

    def test_gate_pending_expires(self):
        """a load that never answered (worker killed, network) blocks the same request for PENDING_SECONDS at most; another request passes at once; a failed load clears the mark"""
        bh = "SIS2024-03"
        req = self.request_of(self.show(self.model(), bh), bh)
        t = 1_000_000.0
        self.assertIs(self.gate(req, bh, now_ms=t), req)
        self.assertIsNone(self.gate(req, bh, now_ms=t + 1000))
        self.assertIs(self.gate(req, bh, now_ms=t + data.PENDING_SECONDS * 1000 + 1), req)
        other = data.with_extra(dict(req, key=req["key"][:4] + ["full"]), None)
        self.assertIs(self.gate(other, bh, now_ms=t + 2000), other)
        with mock.patch.object(self.client, "installation_daily",
                               side_effect=api_client.ApiError(v2_texts.API_INVALID, "test")):
            self.run_loader(req, bh)
        self.assertNotIn("pending", self.key_state[bh])
        self.assertIs(self.gate(req, bh), req)          # the next visit retries

    def test_gate_registered(self):
        """the gate is a clientside callback (request store -> load store, key store); the loader runs on the load store, without an initial call"""
        deps = self.http.get(v3.URL_PREFIX + "_dash-dependencies").get_json()
        gates = [d for d in deps if d.get("clientside_function") and '"card":"tab-load"' in d["output"]]
        self.assertEqual(len(gates), 1)
        self.assertEqual([i["id"] for i in gates[0]["inputs"]], ['{"card":"tab-request","scope":["MATCH"]}'])
        self.assertIn('"card":"tab-key"', gates[0]["output"])
        loaders = [d for d in deps if not d.get("clientside_function") and '"card":"tab-store"' in d["output"]
                   and any('"card":"tab-load"' in i["id"] for i in d["inputs"])]
        self.assertEqual(len(loaders), 1)
        self.assertTrue(loaders[0]["prevent_initial_call"])
        self.assertIn(str(data.PENDING_SECONDS * 1000), data.GATE_JS)

    def test_status_error_is_caught(self):
        """an error while building the status after the fetch: the unexpected-error alert, the cards' empty state, the next visit retries (never no outputs: cards loading forever)"""
        model = self.model()
        bh = "SIS2024-03"
        req = self.request_of(self.show(model, bh), bh)
        with mock.patch.object(data.v2_callbacks, "info_parts", side_effect=RuntimeError("boom")),                 self.assertLogs("nuki.v3", "ERROR"):
            r = self.load(req, bh)
        self.assertIn(v2_texts.UNEXPECTED, text_of(r[sid(data.status_id(bh, "message"))]["children"]))
        self.assertEqual(self.stores[bh]["parts"], {})
        self.assertIsNone(self.key_state[bh]["key"])

    def test_tab_render_makes_no_request(self):
        """building a tab's content (and the disabled tab of a single logger) makes no request; the disabled tab has no data request"""
        model = self.model()
        content = self.show(model, "SIS2024-03")
        self.assertEqual(self.measurements(), [])
        req = self.request_of(content, "SIS2024-03")
        self.assertEqual(req["key"], tabs.cache_key("SIS2024-03", ALL_M9, *PERIOD, "daily"))
        self.assertEqual(req["cards"], ["gt_timeseries", "gt_profile", "trumpet"])
        self.assertIsNone(self.request_of(self.show(model, "SIS2024-03", logger=CAMPBELL_M9), "SIS2024-03"))
        self.assertEqual(self.measurements(), [])

    def test_daily_requests_only(self):
        """Daily: one /daily request set for the period, no /raw; the profile needs nothing more (the trumpet's own request: test_v3_trumpet)"""
        model = self.model()
        self.open(model, "SIS2024-03")
        self.assertEqual(self.measurements("raw"), [])
        daily = self.measurements("daily")
        self.assertEqual(len(daily), len(api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)))

    def test_problems(self):
        """an API error: the alert, the heading names it, the key store is cleared (the next visit retries); no period: a warning, no request"""
        model = self.model()
        req = self.request_of(self.show(model, "SIS2024-03"), "SIS2024-03")
        with mock.patch.object(self.client, "installation_daily",
                               side_effect=api_client.ApiError(v2_texts.API_INVALID, "test")):
            r = self.load(req, "SIS2024-03")
        self.assertIn(v2_texts.API_INVALID, text_of(r[sid(data.status_id("SIS2024-03", "message"))]["children"]))
        self.assertIsNone(self.key_state["SIS2024-03"]["key"])
        self.assertEqual(self.stores["SIS2024-03"]["parts"], {})
        self.load(req, "SIS2024-03")            # retried
        self.assertTrue(self.measurements("daily"))
        n = len(self.measurements())
        _, r = self.open(model, "SIS2026-02", period=(None, None))
        self.assertIn(v2_texts.CHOOSE_PERIOD, text_of(r[sid(data.status_id("SIS2026-02", "message"))]["children"]))
        self.assertEqual(len(self.measurements()), n)

    def test_no_data(self):
        """a period without data at the borehole: an info alert, the cards' empty states"""
        model = self.model()
        _, r = self.open(model, "SIS2024-03", period=("2025-01-01", "2025-01-31"))
        msg = text_of(r[sid(data.status_id("SIS2024-03", "message"))]["children"])
        self.assertIn(texts.TAB_NO_DATA.format(start="2025-01-01", end="2025-01-31"), msg)
        self.assertIsNone(self.part("SIS2024-03", gt_timeseries.NAME)["view"])
        self.assertTrue(self.part("SIS2024-03", gt_profile.NAME)["setup"]["hidden"])
        self.assertNotIn(trumpet.NAME, self.stores["SIS2024-03"]["parts"])     # its own data


class FullTest(BoreholeCase):
    def test_full_requests(self):
        """Full: /raw of the borehole's logger for the period (at most a year; v2's request, no installation=), then /daily (installation=) of the same days for the profile"""
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS, mode="full")
        kinds = [path.rsplit("/", 1)[-1] for path, _ in self.server.requests if "/measurements/" in path]
        self.assertEqual(kinds, ["raw", "daily"])
        raw, daily = self.measurements("raw")[0], self.measurements("daily")[0]
        self.assertEqual({k: v for k, v in raw.items() if k not in ("start", "end")}, {"deveui": "feedbeefcafe0001"})
        self.assertEqual(daily["installation"], "SIS2024-03")
        # the Tekbox also records the mast: only the borehole's ground temperatures are drawn
        fig = self.part("SIS2024-03", gt_timeseries.NAME)["figure"]
        self.assertEqual(len(fig["data"]), 3)
        self.assertTrue(all(t["meta"].split("|")[1] == "GroundTemperature" for t in fig["data"]))
        part = self.part("SIS2024-03", gt_timeseries.NAME)
        self.assertEqual(part["view"]["mode"], "full")
        self.assertTrue(gt_profile.NAME in self.stores["SIS2024-03"]["parts"])
        self.assertTrue(self.part("SIS2024-03", gt_profile.NAME)["store"]["keys"])

    def test_zoom_refetch(self):
        """Full zoom: /raw of the borehole's logger for the window only (one request, no installation=), the traces patched by key; Daily zoom: no request"""
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS, mode="full")
        view = self.part("SIS2024-03", gt_timeseries.NAME)["view"]
        n = len(self.measurements())
        r = self.zoom("SIS2024-03", {"xaxis.range[0]": "2024-10-15 00:00:00", "xaxis.range[1]": "2024-10-16 00:00:00"},
                      view)
        raw = self.measurements("raw")[-1]
        self.assertEqual(len(self.measurements()), n + 1)
        self.assertEqual((raw["start"], raw["end"]), ("2024-10-15T00:00:00Z", "2024-10-16T00:00:00Z"))
        self.assertNotIn("installation", raw)
        self.assertEqual(raw.get("deveui"), "feedbeefcafe0001")
        patch = r[sid({"card": gt_timeseries.NAME, "scope": "SIS2024-03", "part": "graph"})]["figure"]
        self.assertIn("__dash_patch_update", patch)
        xs = [op["params"]["value"] for op in patch["operations"] if op["location"][-1] == "x"]
        self.assertEqual(len(xs), 3)
        self.assertTrue(all(x[0] >= "2024-10-15" and x[-1] <= "2024-10-16T00:00:00" for x in xs))
        # Daily: the zoom is only recorded
        self.open(model, "SIS2026-02")
        daily_view = self.part("SIS2026-02", gt_timeseries.NAME)["view"]
        n = len(self.measurements())
        r = self.zoom("SIS2026-02", {"xaxis.range": ["2026-09-20", "2026-09-21"]}, daily_view)
        self.assertEqual(len(self.measurements()), n)
        self.assertNotIn(sid({"card": gt_timeseries.NAME, "scope": "SIS2026-02", "part": "graph"}), r)

    def test_switch_keeps_zoom(self):
        """the Daily/Full switch keeps a zoom: Daily zoomed, then Full loads /raw for that window only"""
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS)
        view = self.part("SIS2024-03", gt_timeseries.NAME)["view"]
        r = self.zoom("SIS2024-03", {"xaxis.range[0]": "2024-10-15 06:00:00", "xaxis.range[1]": "2024-10-16 06:00:00"},
                      view)
        key_patch = r[sid(data.key_id("SIS2024-03"))]["data"]
        self.key_state["SIS2024-03"]["window"] = key_patch["operations"][0]["params"]["value"]
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS, mode="full")
        raw = self.measurements("raw")
        self.assertEqual(len(raw), 1)
        self.assertEqual((raw[0]["start"], raw[0]["end"]), ("2024-10-15T06:00:00Z", "2024-10-16T06:00:00Z"))

    def test_full_other_logger_no_request(self):
        """Full, All loggers: the station's logger that never recorded the borehole makes no /raw request (T9: the window is the borehole's own data, so the Tekbox's days for SIS2024-03)"""
        model = self.model()
        self.open(model, "SIS2026-02", period=PERIOD, mode="full")
        self.assertEqual([{k: v for k, v in p.items() if k not in ("start", "end")} for p in self.measurements("raw")],
                         [{"station": M9, "serial": "12215"}])
        self.server.requests.clear()
        self.open(model, "SIS2024-03", period=PERIOD, mode="full")      # the Tekbox ended long before the period's end
        self.assertEqual([{k: v for k, v in p.items() if k not in ("start", "end")} for p in self.measurements("raw")],
                         [{"deveui": "feedbeefcafe0001"}])
        self.assertTrue(all(p["installation"] == "SIS2024-03" for p in self.measurements("daily")))


class CardsTest(BoreholeCase):
    def test_profile_part(self):
        """the profile part: the v2 profile store of the tab's daily ground temperatures (3 depths, the drawing template), the slider on the last day"""
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS)
        part = self.part("SIS2024-03", gt_profile.NAME)
        store, setup = part["store"], part["setup"]
        self.assertEqual(store["labels"], ["0.10 m", "0.25 m", "0.50 m"])     # T7: positive (v2: "-0.10 m")
        self.assertEqual(store["depths"], [0.1, 0.25, 0.5])
        self.assertIn("draw", store)
        self.assertIn("Borehole SIS2024-03", store["source"])
        self.assertFalse(setup["hidden"])
        self.assertEqual((setup["min"], setup["max"], setup["value"]),
                         (store["first"], store["first"] + store["n"] - 1, store["first"] + store["n"] - 1))

    def test_profile_values(self):
        """the profile's "Show values" (value_table, VALUES_FN's Python reference): the day's mean, min, max per depth (2 decimals), plus the annual min and max with the envelope "annual" or "both"; the day clamped to the data, the last day by default; no table without a profile"""
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS)
        store = self.part("SIS2024-03", gt_profile.NAME)["store"]
        last = store["first"] + store["n"] - 1
        title, head, rows = gt_profile.value_table(None, "day", store)
        self.assertEqual(title, texts.PROFILE_TABLE_TITLE.format(day="2024-10-18"))
        self.assertEqual(head, ["Depth [m]", "Mean [°C]", "Min [°C]", "Max [°C]"])
        self.assertEqual([r[0] for r in rows], ["0.1", "0.25", "0.5"])
        i = last - store["first"]
        self.assertEqual(rows[0][1:], [f"{store[k][0][i]:.2f}" for k in ("mean", "min", "max")])
        for envelope in ("annual", "both"):
            title, head, rows = gt_profile.value_table(last, envelope, store)
            self.assertEqual(head[4:], ["Annual min [°C]", "Annual max [°C]"])
            self.assertEqual(rows[2][4:], [gt_profile._value(store[k][2][i]) for k in ("amin", "amax")])
        self.assertEqual(gt_profile.value_table(store["first"] - 50, "day", store)[0],
                         texts.PROFILE_TABLE_TITLE.format(day="2024-10-14"))      # clamped to the first day
        self.assertEqual(gt_profile.value_table(last, "nonsense", store)[1], gt_profile.TABLE_HEAD)
        self.assertIsNone(gt_profile.value_table(None, "day", {"keys": []}))
        self.assertIsNone(gt_profile.value_table(None, "day", None))

    def test_profile_values_gaps(self):
        """value_table leaves out a depth without any value shown that day, and leaves a missing value blank"""
        store = {"keys": ["a", "b"], "depths": [0.5, 2.0], "first": 100, "n": 2,
                 "mean": [[1.0, 2.0], [None, 3.0]], "min": [[0.5, 1.5], [None, 2.5]], "max": [[1.5, 2.5], [None, 3.5]],
                 "amin": [[0.0, 0.0], [-1.0, -1.0]], "amax": [[2.0, 2.0], [None, 4.0]],
                 "draw": {"envelopes": {"day": ["day-band", "mean"], "annual": ["annual-max", "annual-min", "mean"],
                                        "both": ["annual-max", "annual-min", "day-band", "mean"]}}}
        self.assertEqual(gt_profile.value_table(100, "day", store)[2], [["0.5", "1.00", "0.50", "1.50"]])
        self.assertEqual(gt_profile.value_table(100, "both", store)[2],
                         [["0.5", "1.00", "0.50", "1.50", "0.00", "2.00"], ["2", "", "", "", "-1.00", ""]])

    def test_profile_card(self):
        """the profile card: the plot PROFILE_STYLE's size (T8: 450 px tall, v3 only: v2 keeps 460, and at most 562 px wide), the drawing template 450 px tall too; the "Show values" fold (closed) under it, filled by the drawing callback with the table of VALUES_FN after v2's drawing"""
        from v2 import figures as v2_figures
        from v3.plots import profile as v3_profile
        from v3.plots.style import PROFILE_STYLE
        card = json.loads(json.dumps(gt_profile.layout("SIS2024-03").to_plotly_json(), default=lambda o: o.to_plotly_json()))
        graph = [c for c in components(card) if c["props"].get("id") == {"card": "gt_profile", "scope": "SIS2024-03",
                                                                          "part": "graph"}][0]
        self.assertEqual(graph["props"]["style"], {"height": "450px", "maxWidth": "562px"})
        self.assertEqual(graph["props"]["style"], PROFILE_STYLE.graph_style())
        self.assertEqual(graph["props"]["figure"]["layout"]["height"], 450)
        folds = [c for c in components(card) if c["type"] == "Details"]
        self.assertEqual(len(folds), 1)
        self.assertNotIn("open", folds[0]["props"])
        self.assertEqual(folds[0]["props"]["children"][1]["props"]["id"],
                         {"card": "gt_profile", "scope": "SIS2024-03", "part": "table"})
        self.assertEqual((v3_profile.PROFILE_HEIGHT, v2_figures.PROFILE_HEIGHT), (450, 460))
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS)
        store = self.part("SIS2024-03", gt_profile.NAME)["store"]
        self.assertEqual(store["draw"]["layout"]["height"], 450)
        self.assertEqual(v2_figures.profile_spec(store, "r")["layout"]["height"], 460)
        js = gt_profile.DRAW_JS
        self.assertIn("dc.nuki.profile(day, envelope, store)", js)
        self.assertIn("function profileValues(dayValue, envelope, store)", js)
        self.assertIn("function valuesTable(title, head, rows, empty)", js)
        self.assertNotIn("return valuesTable(", js)             # the call is to the inlined function
        for text in (gt_profile.TABLE_HEAD, gt_profile.TABLE_HEAD_ANNUAL, texts.PROFILE_TABLE_TITLE,
                     texts.PROFILE_TABLE_EMPTY):
            self.assertIn(json.dumps(text), js)
        self.assertIn('kinds.indexOf("annual-max") >= 0', js)       # as profile.js decides
        deps = self.http.get(v3.URL_PREFIX + "_dash-dependencies").get_json()
        draw = [d for d in deps if d.get("clientside_function") and '"part":"day"' in " ".join(i["id"] for i in d["inputs"])
                and d["output"].startswith('..{"card":"gt_profile","part":"graph"')]
        self.assertEqual(len(draw), 1)
        self.assertTrue(draw[0]["output"].startswith('..{"card":"gt_profile","part":"graph","scope":["MATCH"]}.figure'))
        self.assertTrue(draw[0]["output"].endswith('...{"card":"gt_profile","part":"table","scope":["MATCH"]}.children..'))

    def test_profile_layout_t6(self):
        """T6: the profile card's order: title, the slider row (on top: the day slider between the day steps "−30 d", "‹" and "›", "+30 d", with their tooltips), the plot, the info line (v2's label), the button row (the envelope choice), the fold"""
        card = json.loads(json.dumps(gt_profile.layout("SIS2024-03").to_plotly_json(), default=lambda o: o.to_plotly_json()))
        body = card["props"]["children"]["props"]["children"][-1]
        self.assertEqual(body["props"]["id"]["part"], "body")
        kids = body["props"]["children"]
        self.assertEqual(kids[0]["props"]["className"], "nuki-v3-slider-row")
        steps_row = kids[0]["props"]["children"][1]["props"]
        self.assertEqual(steps_row["className"], "nuki-v3-day-steps")
        parts = [c["props"]["id"]["part"] if "id" in c["props"] else c["props"]["children"]["props"]["id"]["part"]
                 for c in steps_row["children"]]
        self.assertEqual(parts, ["back30", "back1", "day", "fwd1", "fwd30"])
        buttons = [c["props"] for c in steps_row["children"] if c["type"] == "Button"]
        self.assertEqual([(b["children"], b["title"]) for b in buttons],
                         [("\u221230\u00a0d", "30 days back"), ("\u2039", "1 day back"),
                          ("\u203a", "1 day forward"), ("+30\u00a0d", "30 days forward")])
        self.assertTrue(all("btn-outline-primary" in b["className"] and "btn-sm" in b["className"] for b in buttons))
        slider = steps_row["children"][2]["props"]["children"]["props"]
        self.assertEqual(slider["tooltip"], {"placement": "bottom", "always_visible": True, "transform": "nukiDay"})
        self.assertEqual(kids[1]["props"]["id"]["part"], "graph")
        self.assertEqual((kids[2]["props"]["id"]["part"], kids[2]["props"]["className"]),
                         ("label", "nuki-info nuki-v3-plot-info"))
        self.assertEqual(kids[3]["props"]["className"], "nuki-v3-button-row")
        self.assertEqual(kids[3]["props"]["children"][1]["props"]["children"]["props"]["id"]["part"], "envelope")
        self.assertEqual(kids[4]["type"], "Details")

    def test_profile_steps(self):
        """T6: the day steps (step_day, STEP_FN's Python reference): ±1 and ±30 days from the slider's day (None: the last), clamped to the slider's range, none without a range; step_disabled: the back steps off at the first day, the forward ones at the last; both clientside callbacks registered (the step: Inputs the four buttons' n_clicks, Output the slider's value as a duplicate output; the disabled state: Inputs the slider's value, min and max)"""
        self.assertEqual(gt_profile.STEPS, {"back30": -30, "back1": -1, "fwd1": 1, "fwd30": 30})
        self.assertEqual(gt_profile.step_day(120, -1, 100, 160), 119)
        self.assertEqual(gt_profile.step_day(120, 30, 100, 160), 150)
        self.assertEqual(gt_profile.step_day(140, 30, 100, 160), 160)          # clamped
        self.assertEqual(gt_profile.step_day(110, -30, 100, 160), 100)
        self.assertEqual(gt_profile.step_day(None, -1, 100, 160), 159)         # None: the last day
        self.assertIsNone(gt_profile.step_day(120, 1, None, 160))
        self.assertEqual(gt_profile.step_disabled(100, 100, 160), [True, True, False, False])
        self.assertEqual(gt_profile.step_disabled(None, 100, 160), [False, False, True, True])
        self.assertEqual(gt_profile.step_disabled(130, 100, 160), [False, False, False, False])
        self.assertEqual(gt_profile.step_disabled(100, 100, 100), [True, True, True, True])
        self.assertEqual(gt_profile.step_disabled(1, None, None), [True, True, True, True])
        self.assertIn(gt_profile.STEP_FN, gt_profile.STEP_JS)
        self.assertIn(gt_profile.DISABLED_FN, gt_profile.DISABLED_JS)
        self.assertIn(json.dumps(gt_profile.STEPS), gt_profile.STEP_JS)
        deps = self.http.get(v3.URL_PREFIX + "_dash-dependencies").get_json()
        cid = lambda part: json.dumps({"card": "gt_profile", "part": part, "scope": ["MATCH"]}, separators=(",", ":"))  # noqa: E731
        step = [d for d in deps if d.get("clientside_function") and any(i["id"] == cid("back30") for i in d["inputs"])]
        self.assertEqual(len(step), 1)
        self.assertEqual([(i["id"], i["property"]) for i in step[0]["inputs"]],
                         [(cid(p), "n_clicks") for p in ("back30", "back1", "fwd1", "fwd30")])
        self.assertTrue(step[0]["output"].startswith(cid("day") + ".value@"))      # allow_duplicate
        self.assertEqual([(s["id"], s["property"]) for s in step[0]["state"]],
                         [(cid("day"), "value"), (cid("day"), "min"), (cid("day"), "max")])
        self.assertTrue(step[0]["prevent_initial_call"])
        off = [d for d in deps if d.get("clientside_function") and cid("back30") + ".disabled" in d["output"]]
        self.assertEqual(len(off), 1)
        self.assertEqual(off[0]["output"], "..{}..".format("...".join(cid(p) + ".disabled"
                                                                     for p in ("back30", "back1", "fwd1", "fwd30"))))
        self.assertEqual([(i["id"], i["property"]) for i in off[0]["inputs"]],
                         [(cid("day"), "value"), (cid("day"), "min"), (cid("day"), "max")])

    def test_profile_aligned(self):
        """T6: the profile's figure has the trumpet's height and margins (T8: PROFILE_STYLE's, = TRUMPET_STYLE's; v2 keeps PROFILE_MARGIN) and its depth axis reaches DEPTH_PAD times the deeper of its data's depth and the request's depth_max (data.installation_depth: the installation's deepest ground temperature sensor with data in the station model), reversed (T7: positive depths, down), as the trumpet's; v2's profile keeps -1.08 times its own depth"""
        from v2 import figures as v2_figures
        from v3.plots import DEPTH_PAD
        from v3.plots import profile as v3_profile
        from v3.plots.style import PROFILE_STYLE, TRUMPET_STYLE
        model = self.model()
        self.assertEqual(data.installation_depth(model, "SIS2024-03"), 0.5)
        self.assertIsNone(data.installation_depth(model, "NUKI-SIS-M9-MAST"))
        self.assertEqual(data.installation_label(model, "SIS2024-03"), "Borehole SIS2024-03")
        req = self.request_of(self.show(model, "SIS2024-03", period=TEKBOX_DAYS), "SIS2024-03")
        self.assertEqual(req["depth_max"], 0.5)
        self.load(req, "SIS2024-03")
        store = self.part("SIS2024-03", gt_profile.NAME)["store"]
        layout = store["draw"]["layout"]
        self.assertEqual(layout["margin"], TRUMPET_STYLE.margin.as_dict())
        self.assertEqual(layout["margin"], PROFILE_STYLE.margin.as_dict())
        self.assertEqual(layout["height"], TRUMPET_STYLE.height)
        self.assertEqual(layout["yaxis"]["range"], [DEPTH_PAD * 0.5, 0])
        self.assertEqual(v2_figures.profile_spec(store, "r")["layout"]["margin"], v2_figures.PROFILE_MARGIN)
        self.assertEqual(v2_figures.profile_spec(store, "r")["layout"]["yaxis"]["range"], [-1.08 * 0.5, 0])
        deeper = v3_profile.spec(store, "r", depth_max=12.0)["layout"]
        self.assertEqual(deeper["yaxis"]["range"], [DEPTH_PAD * 12.0, 0])
        self.assertEqual(deeper["yaxis"]["title"]["text"], "Depth [m]")
        self.assertEqual(v3_profile.spec(store, "r", depth_max=0.1)["layout"]["yaxis"]["range"], [DEPTH_PAD * 0.5, 0])
        self.assertEqual(v3_profile.depth_range({}, None), [DEPTH_PAD, 0])
        sens = lambda z, ts=("GroundTemperature",): {"relative_z": z, "timeseries": list(ts)}  # noqa: E731
        m = {"installations": [{"identifier": "B", "prefix": None, "label": "L",
                                "sensors": [sens(-1.0), sens(-9.0, ("SensorTemp",)), sens(2.0), sens(None), sens("-3")]}]}
        self.assertEqual(data.installation_depth(m, "B"), 3.0)
        self.assertEqual(data.installation_label(m, "B"), "L")
        self.assertEqual(data.installation_label(m, "X"), "X")
        self.assertIsNone(data.installation_depth(m, "X"))
        self.assertIsNone(data.installation_depth(None, "B"))

    def test_profile_positive_depths(self):
        """T7: the v3 profile shows depths positive, as the trumpet: axis titles "Temperature [°C]" and "Depth [m]", a reversed depth axis (0 on top), positive y values from profile.js (T8: the template's depth_sign +1; no flip in DRAW_JS), the hover text from the positive depth labels ("0.10 m"), "Show values" with positive depths; v2's profile unchanged (round brackets, negative-down axis, labels "-0.10 m")"""
        from v2 import figures as v2_figures
        from v2 import texts as v2_texts_
        from v3.plots import profile as v3_profile
        model = self.model()
        self.open(model, "SIS2024-03", period=TEKBOX_DAYS)
        store = self.part("SIS2024-03", gt_profile.NAME)["store"]
        layout = store["draw"]["layout"]
        self.assertEqual(layout["xaxis"]["title"]["text"], "Temperature [°C]")
        self.assertEqual(layout["yaxis"]["title"]["text"], "Depth [m]")
        self.assertGreater(layout["yaxis"]["range"][0], layout["yaxis"]["range"][1])     # reversed: depth down
        self.assertEqual(layout["xaxis"]["side"], "top")
        # the hover templates show the labels (customdata), not y
        for trace in store["draw"]["traces"].values():
            self.assertNotIn("%{y", trace.get("hovertemplate", ""))
        self.assertEqual(store["labels"], [v3_profile.depth_label(d) for d in store["depths"]])
        self.assertEqual(v3_profile.depth_label(-0.0), "0.00 m")
        self.assertEqual(v3_profile.depth_label(1.5), "1.50 m")
        # T8: the template's depth_sign +1: profile.js draws y = +depth (no flip in DRAW_JS)
        self.assertEqual(store["draw"]["depth_sign"], v3_profile.DEPTH_SIGN)
        self.assertEqual(v3_profile.DEPTH_SIGN, 1)
        js = gt_profile.DRAW_JS
        self.assertNotIn("positiveY", js)
        self.assertIn("return [out[0], out[1],", js)
        self.assertFalse(hasattr(gt_profile, "POSITIVE_Y_FN"))
        self.assertFalse(hasattr(v3_profile, "positive_y"))
        # "Show values": positive depths
        self.assertEqual([r[0] for r in gt_profile.value_table(None, "day", store)[2]], ["0.1", "0.25", "0.5"])
        self.assertIn("String(Number(store.depths[r]))", gt_profile.VALUES_FN)
        # v2's profile is unchanged
        # (v2's store labels "-0.10 m": test_v2_profile; v2's template has no depth_sign, so
        # profile.js draws y = -depth, its default)
        import pathlib
        import v2
        js_v2 = (pathlib.Path(v2.__file__).parent / "assets" / "profile.js").read_text(encoding="utf-8")
        self.assertIn("var sign = (draw.depth_sign === undefined || draw.depth_sign === null) ? -1 : draw.depth_sign;",
                      js_v2)
        self.assertIn("return sign * store.depths[r];", js_v2)
        self.assertNotIn("return -store.depths[r];", js_v2)
        self.assertNotIn("depth_sign", v2_figures.profile_spec(store, "r"))
        v2_layout = v2_figures.profile_spec(store, "r")["layout"]
        self.assertEqual(v2_layout["xaxis"]["title"]["text"], v2_texts_.PROFILE_XAXIS)
        self.assertEqual(v2_layout["yaxis"]["title"]["text"], v2_texts_.PROFILE_YAXIS)
        self.assertEqual((v2_texts_.PROFILE_XAXIS, v2_texts_.PROFILE_YAXIS), ("Temperature (°C)", "Depth (m)"))
        self.assertLess(v2_layout["yaxis"]["range"][0], v2_layout["yaxis"]["range"][1])     # negative down

    def test_profile_full_error(self):
        """Full: a failed /daily for the profile: the time series is shown, the profile says why (the trumpet has its own data)"""
        model = self.model()
        req = self.request_of(self.show(model, "SIS2024-03", period=TEKBOX_DAYS, mode="full"), "SIS2024-03")
        with mock.patch.object(self.client, "installation_daily",
                               side_effect=api_client.ApiError(v2_texts.API_INVALID, "test")):
            self.load(req, "SIS2024-03")
        self.assertIsNotNone(self.part("SIS2024-03", gt_timeseries.NAME)["view"])
        self.assertEqual(self.part("SIS2024-03", gt_profile.NAME)["setup"]["note"],
                         v2_texts.PROFILE_ERROR.format(reason=v2_texts.API_INVALID))
        self.assertNotIn(trumpet.NAME, self.stores["SIS2024-03"]["parts"])

    def test_registered(self):
        """the cards are registered (tabs.MODULES) with their clientside drawing: copy from the tab store (time series, profile), the trumpet's gate on the tab store (to its load store) and copy from its own store, profile (v2's profile.js), trumpet year, the time series' marks (day marker and year band); v3 links profile.js"""
        for name in (gt_timeseries.NAME, gt_profile.NAME, trumpet.NAME):
            self.assertIs(tabs.card(name), {"gt_timeseries": gt_timeseries, "gt_profile": gt_profile,
                                            "trumpet": trumpet}[name])
        deps = self.http.get(v3.URL_PREFIX + "_dash-dependencies").get_json()
        clientside = [d for d in deps if d.get("clientside_function")]
        inputs = [" ".join(i["id"] for i in d["inputs"]) for d in clientside]
        copies = [d["output"] for d, i in zip(clientside, inputs) if "tab-store" in i]
        self.assertEqual(sum(any(f'"card":"{n}"' in out for n in ("gt_timeseries", "gt_profile"))
                             for out in copies), 2)        # the copies of time series and profile
        gates = [d["output"] for d, i in zip(clientside, inputs) if '"card":"tab-store"' in i
                 and '"card":"trumpet-load"' in d["output"]]
        self.assertEqual(len(gates), 1)                     # the trumpet's gate: tab store -> its load store
        own = [d["output"] for d, i in zip(clientside, inputs) if '"card":"trumpet-store"' in i]
        self.assertEqual(len(own), 1)                       # the trumpet's copy from its own store
        self.assertIn('"card":"trumpet","part":"drawn"', own[0])
        # the profile drawing, the day steps' disabled states and the time series' marks (day
        # marker, trumpet year band)
        self.assertEqual(sum('"part":"day"' in i for i in inputs), 3)
        # the trumpet year: its drawing and the time series' marks
        self.assertEqual(sum('"part":"year"' in i for i in inputs), 2)
        marks = [d["output"] for d, i in zip(clientside, inputs) if '"part":"day"' in i and '"part":"year"' in i]
        self.assertEqual(len(marks), 1)
        self.assertTrue(marks[0].startswith('{"card":"gt_timeseries","part":"graph","scope":["MATCH"]}.figure@'))
        body = self.http.get(v3.URL_PREFIX).get_data(as_text=True)
        self.assertRegex(body, r'src="/app/nuki/assets/profile\.js\?m=\d+"')
        self.assertIn("nuki.profile", gt_profile.DRAW_JS)


if __name__ == "__main__":
    unittest.main()
