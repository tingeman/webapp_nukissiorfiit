"""Unit tests of the comparison axis of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T8;
app/v3/cards/compare.py): the "Compare with…" picker of the gt_timeseries and generic_lines
cards, the comparison overlay (``timeseries.comparison_overlay``, composed in the browser;
here with its Python reference ``timeseries.compose``), the requests it makes (counted at the
stub API, tests/fake_api.py) and how the picks follow the tab, the logger, the mast, Daily/Full
and the Full zoom. Driven over HTTP with Flask's test client, as test_v3_borehole.py does (its
helpers are reused). Fixture data: tests/fixtures/make_fixtures.py (Mast 9: SIS2024-03 and
the mast's Tekbox series 2024-10-14..18, SIS2026-02 and the mast's Campbell series
2026-09-19..23; each device's battery is a device sensor). Each test's docstring is its name
in the test output ("unit: v3_compare: <docstring>")."""
import copy
import datetime as dt
import unittest

import plotly.graph_objects as go

from support import config  # noqa: F401  (sets up sys.path and the settings)

from v2 import api_client, figures  # noqa: E402
from v3 import texts  # noqa: E402
from v3.cards import compare, data, generic_lines, gt_timeseries  # noqa: E402
from v3.plots import timeseries  # noqa: E402

from test_v3_borehole import PERIOD, TEKBOX_DAYS, BoreholeCase, sid  # noqa: E402
from test_v3_page import ALL_M9, CAMPBELL_M9, M9, MAST_M9, TEKBOX_M9, components  # noqa: E402
from test_v3_plots import daily_series  # noqa: E402

GT = gt_timeseries.NAME
GEN = generic_lines.NAME
BH = "SIS2024-03"
AIR = f"installation:{MAST_M9}|Weather Sensor|AirTemp"
PRESSURE = f"installation:{MAST_M9}|Weather Sensor|BarometricPressure"
X_ANGLE = f"installation:{MAST_M9}|Dual Axis Inclinometer|XAngle"
BH2_GT1 = "installation:SIS2026-02|GroundTemp01|GroundTemperature"
BAT_TEKBOX = f"device:{TEKBOX_M9}|BatteryVoltage|BatteryVoltage"


def apply_patch(value, patch):
    """A Dash Patch (JSON) applied as the browser applies it (Assign operations)."""
    out = copy.deepcopy(value)
    for op in patch["operations"]:
        assert op["operation"] == "Assign", op
        loc = op["location"]
        node = out
        for k in loc[:-1]:
            if isinstance(node, dict) and node.get(k) is None:
                node[k] = {}
            node = node[k]
        node[loc[-1]] = op["params"]["value"]
    return out


def is_patch(v) -> bool:
    return isinstance(v, dict) and "__dash_patch_update" in v


def row_names(fig) -> list:
    return [a.get("name") for a in fig["layout"].get("annotations", []) if (a.get("name") or "").startswith("row:")]


class CompareCase(BoreholeCase):
    def setUp(self):
        super().setUp()
        self.requests_ = {}         # scope -> the current request (as the browser holds it)

    def open(self, model, scope, logger=ALL_M9, period=PERIOD, mode="daily"):
        req, r = super().open(model, scope, logger, period, mode)
        self.requests_[scope] = req
        self.contents = getattr(self, "contents", {})
        return req, r

    def drawn(self, scope, card):
        """The card's copy callback in Python (data.copy_js + compare.copy_body, for a store
        that holds the request's data): (figure, view, picker value) as the browser draws them
        from the tab store."""
        store = self.stores[scope]
        part = store["parts"][card]
        mine = lambda s: s if s and s.get("key") == store["key"] else None  # noqa: E731
        slot = mine(part.get("pick")) or mine(part.get("compare"))
        picks = list(slot.get("picks") or []) if slot else list(part.get("picks") or [])
        if not part.get("view"):
            return part["figure"], None, picks
        view = dict(part["view"], picks=picks)
        if not slot or not slot.get("traces"):
            fig = part["figure"]
            if slot and slot.get("revision"):
                fig = dict(fig, layout=dict(fig["layout"], uirevision=slot["revision"]))
            return fig, view, picks
        view.update(keys=part["view"]["keys"] + slot["keys"], rows=part["view"]["rows"] + slot["rows"],
                    compare=slot["items"])
        return timeseries.compose(part["figure"], slot), view, picks

    def pick(self, scope, card, value, view=False, req=None, key_state=False):
        """The pick callback (``pick_<card>``) with the picker's new value (``view``: the
        card's view store, default the drawn one; ``req``, ``key_state``: the request and the
        key store it gets, default the current ones: other values make a late answer to an
        earlier pick); applies the store patches to the current stores as the browser does.
        Returns the response."""
        cid = lambda part: {"card": card, "scope": scope, "part": part}  # noqa: E731
        if view is False:
            _fig, view, _ = self.drawn(scope, card)
        outs = [(cid(compare.PICKER), "options"), (data.store_id(scope), "data"), (data.key_id(scope), "data")]
        outs += [(data.status_id(scope, p), "children") for p in ("message", "heading", "info")]
        outs += [(cid(compare.PICKER), "value")]
        r = self.post(f"pick_{card}", outs, [(cid(compare.PICKER), "value", value)],
                      state=[(data.request_id(scope), "data", req or self.requests_[scope]),
                             (data.key_id(scope), "data",
                              self.key_state.get(scope) if key_state is False else key_state),
                             (cid("view"), "data", view)])
        store = r.get(sid(data.store_id(scope)), {}).get("data")
        if store is not None:
            self.stores[scope] = apply_patch(self.stores[scope], store) if is_patch(store) else store
        key = r.get(sid(data.key_id(scope)), {}).get("data")
        if key is not None:
            self.key_state[scope] = apply_patch(self.key_state.get(scope) or {}, key) if is_patch(key) else key
        return r

    def picker_value(self, r, scope, card):
        return r.get(sid({"card": card, "scope": scope, "part": compare.PICKER}), {}).get("value")

    def options(self, r, scope, card):
        return r[sid({"card": card, "scope": scope, "part": compare.PICKER})]["options"]

    def picker_in(self, content, scope, card):
        found = [c["props"] for c in components(content)
                 if c["props"].get("id") == {"card": card, "scope": scope, "part": compare.PICKER}]
        return found[0] if found else None

    def filtered(self, kind=None):
        """The comparison requests (filtered: sensor_name__in)."""
        return [p for p in self.measurements(kind) if "sensor_name__in" in p]

    def own(self, kind=None):
        """The tab's own requests (installation=, no filter)."""
        return [p for p in self.measurements(kind) if "sensor_name__in" not in p]


class OptionsTest(CompareCase):
    def test_options_exclude_own(self):
        """the picker in the card header: a borehole card offers the station's series without its own ground temperatures, the mast card without the mast's series; labels prefixed by installation or device"""
        model = self.model()
        content = self.show(model, BH)
        picker = self.picker_in(content, BH, GT)
        self.assertIsNotNone(picker)
        self.assertTrue(picker["multi"] and picker["searchable"])
        self.assertEqual(picker["value"], [])
        self.assertEqual(picker["placeholder"], "Add a series from this station")
        values = [o["value"] for o in picker["options"]]
        self.assertFalse(any(v.startswith(f"installation:{BH}|") for v in values))
        self.assertIn(BH2_GT1, values)
        self.assertIn(AIR, values)
        self.assertIn(BAT_TEKBOX, values)
        labels = {o["value"]: o["label"] for o in picker["options"]}
        self.assertEqual(labels[AIR], "Mast · Air temperature (°C)")
        self.assertTrue(labels[BH2_GT1].startswith("Borehole SIS2026-02 · "))
        self.assertEqual([it["value"] for it in self.request_of(content, BH)["compare"]], values)
        mast = self.picker_in(self.show(model, MAST_M9), MAST_M9, GEN)
        mvalues = [o["value"] for o in mast["options"]]
        self.assertFalse(any(v.startswith(f"installation:{MAST_M9}|") for v in mvalues))
        self.assertIn(f"installation:{BH}|GroundTemp01|GroundTemperature", mvalues)
        # the Recording devices tab has no picker and no comparison items
        devices = self.show(model, "_devices")
        self.assertIsNone(self.picker_in(devices, "_devices", "devices"))
        self.assertNotIn("compare", self.request_of(devices, "_devices"))

    def test_options_follow_logger(self):
        """a single logger: only the series that logger recorded (the Tekbox: no X angle, no SIS2026-02)"""
        model = self.model()
        picker = self.picker_in(self.show(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS), BH, GT)
        values = [o["value"] for o in picker["options"]]
        self.assertIn(AIR, values)
        self.assertIn(BAT_TEKBOX, values)
        self.assertNotIn(X_ANGLE, values)
        self.assertNotIn(BH2_GT1, values)
        self.assertFalse(any(v.startswith(f"device:{CAMPBELL_M9}") for v in values))

    def test_third_option_disabled(self):
        """with 2 picks every other option is disabled; removing one frees them"""
        model = self.model()
        self.open(model, BH)
        r = self.pick(BH, GT, [AIR, BAT_TEKBOX])
        opts = self.options(r, BH, GT)
        self.assertEqual({o["value"] for o in opts if not o["disabled"]}, {AIR, BAT_TEKBOX})
        self.assertTrue(len(opts) > 2)
        r = self.pick(BH, GT, [AIR])
        self.assertFalse(any(o["disabled"] for o in self.options(r, BH, GT)))
        # more than 2 sent anyway: only the first 2 are kept
        r = self.pick(BH, GT, [AIR, BAT_TEKBOX, BH2_GT1])
        self.assertEqual(data.stored_picks(self.key_state[BH]), [AIR, BAT_TEKBOX])


class PickTest(CompareCase):
    def test_no_picks(self):
        """no picks: no comparison row, no comparison request; the store keeps the figure without overlay"""
        model = self.model()
        self.open(model, BH)
        self.assertEqual(self.filtered(), [])
        part = self.part(BH, GT)
        self.assertIsNone(part["compare"])
        self.assertEqual(part["picks"], [])
        fig, view, picks = self.drawn(BH, GT)
        self.assertNotIn("row:compare", row_names(fig))
        self.assertEqual(picks, [])
        self.assertIn("base", view)

    def test_one_pick(self):
        """1 pick: a comparison row at the bottom of the same figure, exactly one filtered request per chunk, no request for the tab's own data"""
        model = self.model()
        self.open(model, BH)
        n_own = len(self.own())
        base_fig, base_view, _ = self.drawn(BH, GT)
        r = self.pick(BH, GT, [AIR])
        chunks = api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)
        reqs = self.filtered("daily")
        self.assertEqual(len(reqs), len(chunks))
        self.assertEqual(len(self.own()), n_own)        # no base refetch
        self.assertEqual(self.filtered("raw"), [])
        p = reqs[0]
        self.assertEqual((p.get("installation"), p["sensor_name__in"], p["timeseries_name"]),
                         (MAST_M9, "Weather Sensor", "AirTemp"))
        self.assertTrue(all("deveui" not in p and "serial" not in p for p in reqs))
        self.assertEqual(data.stored_picks(self.key_state[BH]), [AIR])
        self.assertIsNone(r[sid(data.status_id(BH, "message"))]["children"])
        fig, view, picks = self.drawn(BH, GT)
        self.assertEqual(picks, [AIR])
        names = row_names(fig)
        self.assertEqual(names[-1], "row:compare")
        self.assertEqual(len(names), len(row_names(base_fig)) + 1)
        go.Figure(fig)       # a valid figure
        n = len(base_view["base"]["px"])
        self.assertTrue(all(fig["layout"][f"xaxis{r if r > 1 else ''}"]["matches"] == f"x{n + 1}"
                            for r in range(1, n + 1)))      # linked x: all match the bottom axis
        self.assertEqual(fig["layout"]["height"], base_fig["layout"]["height"] + figures.ROW_PX + figures.GAP_PX)
        self.assertEqual(fig["data"][-1]["meta"], data.compare_key(AIR))
        self.assertEqual(fig["data"][-1]["xaxis"], f"x{n + 1}")
        # All loggers: the mast's air temperature of both loggers, joined (2024 and 2026)
        xs = [x for x in fig["data"][-1]["x"] if x]
        self.assertTrue(xs[0].startswith("2024") and xs[-1].startswith("2026"), (xs[0], xs[-1]))
        self.assertEqual(view["keys"][-1], data.compare_key(AIR))
        self.assertEqual(view["compare"][0]["value"], AIR)
        # the domains keep the rows apart, the base row above the comparison row
        self.assertGreater(fig["layout"]["yaxis"]["domain"][0], fig["layout"][f"yaxis{n + 1}"]["domain"][1])
        # same picks again: nothing
        before = len(self.measurements())
        r = self.pick(BH, GT, [AIR])
        self.assertEqual(len(self.measurements()), before)
        self.assertNotIn(sid(data.store_id(BH)), r)

    def test_unpick(self):
        """removing every pick removes the row, without any request"""
        model = self.model()
        self.open(model, BH)
        self.pick(BH, GT, [AIR])
        before = len(self.measurements())
        self.pick(BH, GT, [])
        self.assertEqual(len(self.measurements()), before)
        fig, _view, picks = self.drawn(BH, GT)
        self.assertNotIn("row:compare", row_names(fig))
        self.assertEqual((picks, data.stored_picks(self.key_state[BH])), ([], []))

    def test_two_units_right_axis(self):
        """2 picks of different units: the second on a right-hand axis of the comparison row; the legend inside the row"""
        model = self.model()
        self.open(model, BH)
        n_own = len(self.own())
        self.pick(BH, GT, [AIR, BAT_TEKBOX])
        self.assertEqual(len(self.own()), n_own)
        chunks = api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)
        self.assertEqual(len(self.filtered("daily")), 2 * len(chunks))
        bat = [p for p in self.filtered() if p["sensor_name__in"] == "BatteryVoltage"]
        self.assertTrue(bat and all(p.get("deveui") == "feedbeefcafe0001" for p in bat))
        fig, view, _ = self.drawn(BH, GT)
        go.Figure(fig)
        n = len(view["base"]["px"])
        right = fig["layout"][f"yaxis{n + 2}"]
        self.assertEqual((right["overlaying"], right["side"], right["anchor"]), (f"y{n + 1}", "right", f"x{n + 1}"))
        self.assertEqual(right["title"]["text"], "V")
        self.assertEqual(fig["data"][-1]["yaxis"], f"y{n + 2}")
        legend = fig["layout"][f"legend{n + 1}"]
        self.assertEqual((legend["orientation"], legend["y"]), ("h", fig["layout"][f"yaxis{n + 1}"]["domain"][1]))
        self.assertTrue(all(t["showlegend"] for t in fig["data"][-2:]))

    def test_mast_tab(self):
        """the mast tab's generic card: a pick (a borehole's ground temperature) adds the row, one request per chunk, bands included"""
        model = self.model()
        self.open(model, MAST_M9)
        n_own = len(self.own())
        gt1 = f"installation:{BH}|GroundTemp01|GroundTemperature"
        self.pick(MAST_M9, GEN, [gt1])
        chunks = api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)
        self.assertEqual(len(self.filtered("daily")), len(chunks))
        self.assertEqual(len(self.own()), n_own)
        self.assertEqual(self.filtered()[0]["installation"], BH)
        fig, _view, _ = self.drawn(MAST_M9, GEN)
        go.Figure(fig)
        self.assertEqual(row_names(fig)[-1], "row:compare")
        cmp_traces = [t for t in fig["data"] if t.get("legend") == fig["data"][-1].get("legend")]
        self.assertTrue(any(t.get("fill") == "toself" for t in cmp_traces))       # the band


class FollowTest(CompareCase):
    def test_controls_fetch_base_and_picks(self):
        """a period change loads the tab's own data and the picks together: one request set each"""
        model = self.model()
        self.open(model, BH)
        self.pick(BH, GT, [AIR])
        n_own, n_cmp = len(self.own()), len(self.filtered())
        self.open(model, BH, period=TEKBOX_DAYS)
        self.assertEqual(len(self.own()), n_own + 1)
        self.assertEqual(len(self.filtered()), n_cmp + 1)
        p = self.filtered()[-1]
        self.assertEqual((p["start"][:10], p["sensor_name__in"]), ("2024-10-14", "Weather Sensor"))
        fig, _view, picks = self.drawn(BH, GT)
        self.assertEqual(picks, [AIR])
        self.assertEqual(row_names(fig)[-1], "row:compare")
        go.Figure(fig)

    def test_picks_survive_tab_switch(self):
        """picks are per tab: another tab has none, and back to the tab with the same controls draws them again without a request"""
        model = self.model()
        self.open(model, BH)
        self.pick(BH, GT, [AIR])
        self.open(model, "SIS2026-02")
        self.assertEqual(self.part("SIS2026-02", GT)["picks"], [])
        n = len(self.measurements())
        self.open(model, BH)
        self.assertEqual(len(self.measurements()), n)
        self.assertEqual(data.stored_picks(self.key_state[BH]), [AIR])
        fig, _view, picks = self.drawn(BH, GT)
        self.assertEqual(picks, [AIR])
        self.assertEqual(row_names(fig)[-1], "row:compare")

    def test_mast_change_clears(self):
        """a mast change makes new, empty tab stores: no picks"""
        model = self.model()
        r = self.post("make_stores", [("tab-stores", "children"), ("tab-stores-rev", "data")],
                      [("model", "data", model)])
        stores = r["tab-stores"]["children"]
        keys = [s["props"]["data"] for s in stores if s["props"]["id"].get("card") == data.KEY]
        self.assertTrue(keys)
        self.assertTrue(all(k is None for k in keys))

    def test_logger_change_filters(self):
        """a logger change drops the picks that logger did not record; the others are fetched narrowed to it"""
        model = self.model()
        self.open(model, BH)
        self.pick(BH, GT, [AIR, BH2_GT1])
        n = len(self.filtered())
        self.open(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS)
        self.assertEqual(data.stored_picks(self.key_state[BH]), [AIR])
        new = self.filtered()[n:]
        self.assertEqual(len(new), 1)
        self.assertEqual((new[0]["sensor_name__in"], new[0].get("deveui")), ("Weather Sensor", "feedbeefcafe0001"))
        _fig, _view, picks = self.drawn(BH, GT)
        self.assertEqual(picks, [AIR])

    def test_pick_error(self):
        """a failing comparison request: an alert, the figure and the picks stay as they were"""
        model = self.model()
        self.open(model, BH)
        self.server.force = (500, b"boom")
        r = self.pick(BH, GT, [AIR])
        self.server.force = None
        self.assertIn("could not be loaded", str(r[sid(data.status_id(BH, "message"))]["children"]))
        self.assertIsNone(self.part(BH, GT)["compare"])
        self.assertIsNone(self.part(BH, GT)["pick"])
        self.assertEqual(data.stored_picks(self.key_state[BH]), [])
        # the picker goes back to what is drawn (nothing)
        self.assertEqual(r[sid({"card": GT, "scope": BH, "part": compare.PICKER})]["value"], [])
        self.assertEqual(self.drawn(BH, GT)[2], [])


class RaceTest(CompareCase):
    """Picks and loads that cross (PLAN_v3-layout_COMPLETE.md T10 review): the picker always shows what
    is drawn; a late answer never lands on another selection."""

    def test_late_pick_after_load(self):
        """a pick answered after a controls change has loaded: its overlay (old key) is not drawn, the picker shows the load's picks (none), the key store keeps the load's picks; the picker's echo makes no request"""
        model = self.model()
        old_req, _ = self.open(model, BH)
        _fig, old_view, _ = self.drawn(BH, GT)
        old_keys = copy.deepcopy(self.key_state[BH])
        self.open(model, BH, period=TEKBOX_DAYS)        # the controls change, the load lands first
        new_key = self.stores[BH]["key"]
        r = self.pick(BH, GT, [AIR], view=old_view, req=old_req, key_state=old_keys)    # the late answer
        self.assertTrue(is_patch(r[sid(data.store_id(BH))]["data"]))
        self.assertEqual(self.part(BH, GT)["pick"]["key"], old_req["key"])
        fig, view, picks = self.drawn(BH, GT)
        self.assertEqual(picks, [])
        self.assertNotIn("row:compare", row_names(fig))
        self.assertEqual((view["key"], view["picks"]), (new_key, []))
        self.assertEqual(data.stored_picks(self.key_state[BH]), [])
        n = len(self.measurements())
        r = self.pick(BH, GT, picks)                    # the copy callback's echo into the picker
        self.assertEqual(len(self.measurements()), n)
        self.assertNotIn(sid(data.store_id(BH)), r)
        self.assertNotIn(sid(data.key_id(BH)), r)

    def test_pick_before_load_answer(self):
        """a pick answered before a load that started earlier: the load replaces it, and the picker, the drawing and the key store agree (the load's picks)"""
        model = self.model()
        self.open(model, BH)
        before = copy.deepcopy(self.key_state[BH])
        req = self.request_of(self.show(model, BH, period=TEKBOX_DAYS), BH)
        self.requests_[BH] = req
        go = self.gate(req, BH)                         # the load starts with the key store before the pick
        old_req = dict(req, key=before["key"], start=PERIOD[0], end=PERIOD[1])
        self.pick(BH, GT, [AIR], req=old_req)           # the pick of the old tab content lands first
        self.key_state[BH] = dict(before, pending=self.key_state[BH].get("pending"))
        self.run_loader(go, BH)
        fig, view, picks = self.drawn(BH, GT)
        self.assertEqual((picks, view["picks"], data.stored_picks(self.key_state[BH])), ([], [], []))
        self.assertNotIn("row:compare", row_names(fig))

    def test_pick_while_not_drawn(self):
        """the picker starts disabled (enabled once the tab's data is drawn); a pick without the tab's data drawn is only remembered, no request"""
        model = self.model()
        content = self.show(model, BH)
        self.assertTrue(self.picker_in(content, BH, GT)["disabled"])
        self.open(model, BH)
        r = self.pick(BH, GT, [AIR], view=None)
        self.assertEqual(self.filtered(), [])
        self.assertNotIn(sid(data.store_id(BH)), r)
        self.assertEqual(data.stored_picks(self.key_state[BH]), [AIR])

    def test_key_store_follows_drawn(self):
        """picks equal to the drawn ones but not to the key store's: the key store is set to them, no request"""
        model = self.model()
        self.open(model, BH)
        key = data.picks_key(self.key_state[BH]["key"])
        self.key_state[BH]["picks"][key] = [AIR]
        n = len(self.measurements())
        r = self.pick(BH, GT, [])
        self.assertEqual(len(self.measurements()), n)
        self.assertNotIn(sid(data.store_id(BH)), r)
        self.assertEqual(data.stored_picks(self.key_state[BH]), [])

    def test_profile_and_trumpet_keep_setting(self):
        """a pick patches the tab store without a new load id ("rev"), so the profile copy (drawn once per load) keeps the day; the trumpet draws from its own store (a pick does not change it), once per trumpet load, so it keeps the year"""
        model = self.model()
        self.open(model, BH)
        rev = self.stores[BH]["rev"]
        self.assertTrue(rev)
        r = self.pick(BH, GT, [AIR])
        patch = r[sid(data.store_id(BH))]["data"]
        self.assertTrue(all(op["location"][:2] == ["parts", GT] for op in patch["operations"]))
        self.assertEqual(self.stores[BH]["rev"], rev)
        self.open(model, BH, period=TEKBOX_DAYS)
        self.assertNotEqual(self.stores[BH]["rev"], rev)
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        for card, store in (("gt_profile", "tab-store"), ("trumpet", "trumpet-store")):
            copy_ = next(d for d in deps if d.get("clientside_function") and f'"card":"{store}"' in
                         " ".join(i["id"] for i in d["inputs"]) and f'"card":"{card}","part":"drawn"' in d["output"])
            self.assertIn({"id": f'{{"card":"{card}","part":"drawn","scope":["MATCH"]}}', "property": "data"},
                          copy_["state"])
        self.assertIn("rev === drawn", data.copy_js("x", "return [1];", once=1))


class CommaTest(CompareCase):
    """Sensor names with a comma cannot go into sensor_name__in (api_client.filtered_params)."""

    def comma_item(self):
        return {"value": "installation:X|Wind, gust|WindSpeed", "label": "Mast · Wind",
                "fetch": {"station": M9, "installation": MAST_M9, "sensor_names": ["Wind, gust"],
                          "timeseries_name": "WindSpeed", "logger": None}}

    def test_pick_comma_name(self):
        """a pick of such a series (were it offered): an alert, no request, no server error; the picker goes back to what is drawn"""
        model = self.model()
        req, _ = self.open(model, BH)
        req = dict(req, compare=req["compare"] + [self.comma_item()])
        n = len(self.measurements())
        r = self.pick(BH, GT, [self.comma_item()["value"]], req=req)
        self.assertEqual(len(self.measurements()), n)
        self.assertIn(texts.FILTER_UNSUPPORTED, str(r[sid(data.status_id(BH, "message"))]["children"]))
        self.assertEqual(self.picker_value(r, BH, GT), [])

    def test_load_comparison_comma_name(self):
        """the loader with such a pick: the comparison error, the tab's own data still drawn, no request for it"""
        model = self.model()
        req = self.request_of(self.show(model, BH), BH)
        item = self.comma_item()
        req = dict(req, compare=req["compare"] + [item])
        self.requests_[BH] = req
        self.key_state[BH] = {"key": None, "picks": {data.picks_key(None): [item["value"]]}}
        r = self.load(req, BH)
        self.assertEqual(self.filtered(), [])
        self.assertIn(texts.FILTER_UNSUPPORTED, str(r[sid(data.status_id(BH, "message"))]["children"]))
        self.assertTrue(self.part(BH, GT)["view"])


class FullTest(CompareCase):
    def test_full_pick_and_zoom(self):
        """Full: a pick fetches /raw of the pick for the loaded window (one request) and resets the zoom; the zoom refetches the tab's window and the pick (one request each), both patched"""
        model = self.model()
        self.open(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS, mode="full")
        n_own = len(self.own())
        self.pick(BH, GT, [AIR])
        self.assertEqual(len(self.own()), n_own)
        raw = self.filtered("raw")
        self.assertEqual(len(raw), 1)
        self.assertEqual(self.filtered("daily"), [])
        self.assertEqual(raw[0].get("deveui"), "feedbeefcafe0001")
        ov = self.part(BH, GT)["pick"]
        self.assertTrue(any(path == ["layout", "uirevision"] for path, _ in ov["set"]))
        fig, view, _ = self.drawn(BH, GT)
        go.Figure(fig)
        n_raw = len(self.own("raw"))
        r = self.zoom(BH, {"xaxis.range[0]": "2024-10-15 00:00:00", "xaxis.range[1]": "2024-10-16 00:00:00"}, view)
        self.assertEqual(len(self.own("raw")), n_raw + 1)
        zoom_own = self.own("raw")[-1]
        zoom_cmp = self.filtered("raw")[-1]
        self.assertEqual(len(self.filtered("raw")), 2)
        for p in (zoom_own, zoom_cmp):
            self.assertEqual((p["start"], p["end"]), ("2024-10-15T00:00:00Z", "2024-10-16T00:00:00Z"))
        patch = r[sid({"card": GT, "scope": BH, "part": "graph"})]["figure"]
        cmp_index = view["keys"].index(data.compare_key(AIR))
        xs = {op["location"][1]: op["params"]["value"] for op in patch["operations"]
              if op["location"][0] == "data" and op["location"][-1] == "x"}
        self.assertIn(cmp_index, xs)
        self.assertTrue(xs[cmp_index] and all("2024-10-15" <= x <= "2024-10-16T00:00:00" for x in xs[cmp_index] if x))
        # the comparison row's title is rewritten too
        ann = view["rows"][-1][2]
        self.assertTrue(any(op["location"][:3] == ["layout", "annotations", ann] for op in patch["operations"]))

    def test_full_clear_resets_zoom(self):
        """Full: clearing the picks after a zoom resets the zoom too (a new uirevision; the stored traces are the loaded window's), the key store's window back to the loaded one; no request"""
        model = self.model()
        self.open(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS, mode="full")
        self.pick(BH, GT, [AIR])
        self.key_state[BH]["window"] = ["2024-10-15T00:00:00+00:00", "2024-10-16T00:00:00+00:00"]      # zoomed
        n = len(self.measurements())
        before = self.drawn(BH, GT)[0]["layout"]["uirevision"]
        self.pick(BH, GT, [])
        self.assertEqual(len(self.measurements()), n)
        slot = self.part(BH, GT)["pick"]
        self.assertEqual((slot["picks"], slot["key"]), ([], self.stores[BH]["key"]))
        fig, view, picks = self.drawn(BH, GT)
        self.assertNotIn("row:compare", row_names(fig))
        self.assertEqual(picks, [])
        self.assertEqual(fig["layout"]["uirevision"], slot["revision"])
        self.assertNotIn(fig["layout"]["uirevision"], (before, self.part(BH, GT)["figure"]["layout"]["uirevision"]))
        self.assertEqual(self.key_state[BH]["window"], self.key_state[BH]["loaded_window"])
        # Daily: clearing keeps the zoom (no new uirevision)
        self.open(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS)
        self.pick(BH, GT, [AIR])
        self.pick(BH, GT, [])
        self.assertIsNone(self.part(BH, GT)["pick"]["revision"])

    def test_daily_full_switch(self):
        """the picks follow the Daily/Full switch: Full loads the tab's /raw and the pick's /raw"""
        model = self.model()
        self.open(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS)
        self.pick(BH, GT, [AIR])
        self.open(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS, mode="full")
        self.assertEqual(len(self.filtered("raw")), 1)
        fig, _view, picks = self.drawn(BH, GT)
        self.assertEqual(picks, [AIR])
        self.assertEqual(row_names(fig)[-1], "row:compare")


class OverlayTest(unittest.TestCase):
    def test_compose_equals_figure(self):
        """the composed overlay equals timeseries.figure with the comparison row: domains, axes, titles, legends, height, traces"""
        series = daily_series()
        for rows_, band, cmp_ in (
                (timeseries.rows(series, keys=["ground"]), False, api_client.weather(series, "AirTemp")),
                (timeseries.rows(series, keys=["ground", "air"]), True,
                 api_client.weather(series, "AirTemp") + api_client.battery(series))):
            whole, keys, _ = timeseries.figure(rows_, "daily", "r", comparison=cmp_, band=band)
            base, base_keys, _ = timeseries.figure(rows_, "daily", "r", band=band)
            ov = timeseries.comparison_overlay(timeseries.base_geometry(rows_, base, base_keys), cmp_, "daily",
                                               band=band)
            got = timeseries.compose(base.to_plotly_json(), ov)
            want = whole.to_plotly_json()
            go.Figure(got)
            self.assertEqual(got["layout"]["height"], want["layout"]["height"])
            for name in [k for k in want["layout"] if k.startswith(("xaxis", "yaxis", "legend"))]:
                self.assertEqual(got["layout"][name], want["layout"][name], name)
            self.assertEqual(sorted(a["name"] for a in got["layout"]["annotations"]),
                             sorted(a["name"] for a in want["layout"]["annotations"]))
            by_name = {a["name"]: a for a in want["layout"]["annotations"]}
            for a in got["layout"]["annotations"]:
                self.assertAlmostEqual(a["y"], by_name[a["name"]]["y"])
            self.assertEqual(len(got["data"]), len(want["data"]))
            self.assertEqual(sorted(base_keys + ov["keys"], key=str), sorted(keys, key=str))

    def test_no_overlay(self):
        """no comparison data or no base rows: no overlay, compose returns the figure"""
        series = daily_series()
        rows_ = timeseries.rows(series, keys=["ground"])
        base, keys, _ = timeseries.figure(rows_, "daily", "r")
        geo = timeseries.base_geometry(rows_, base, keys)
        self.assertIsNone(timeseries.comparison_overlay(geo, [], "daily"))
        self.assertIsNone(timeseries.comparison_overlay({"px": []}, api_client.battery(series), "daily"))
        fig = base.to_plotly_json()
        self.assertIs(timeseries.compose(fig, None), fig)

    def test_picker_options(self):
        """picker_options: all enabled below 2 picks; with 2 the others disabled"""
        items = [{"value": v, "label": v.upper()} for v in "abc"]
        self.assertFalse(any(o["disabled"] for o in compare.picker_options(items, ["a"])))
        self.assertEqual([o["disabled"] for o in compare.picker_options(items, ["a", "c"])], [False, True, False])


if __name__ == "__main__":
    unittest.main()
