"""Unit tests of the mast tab of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T6): the
generic_lines card (every time series of the installation, one panel per unit group) on the
"installation" fetcher of the shared tab data loading (app/v3/cards/data.py), driven over
HTTP with Flask's test client against the stub monitoring_db API (tests/fake_api.py), as
test_v3_borehole.py does (its helpers are reused). The fixture data is described in
tests/fixtures/make_fixtures.py (Mast 9's mast NUKI-SIS-M9-MAST: weather and inclination
sensors of the Tekbox 2024-10-14..18 and of the Campbell 2026-09-19..23; the battery is a
health sensor without installation, so not on the mast). Each test's docstring is its name in
the test output ("unit: v3_mast: <docstring>")."""
import copy
import datetime as dt
import unittest

from support import config  # noqa: F401  (sets up sys.path and the settings)

from v2 import api_client, texts as v2_texts  # noqa: E402
from v3 import tabs, texts  # noqa: E402
from v3.cards import data, generic_lines  # noqa: E402
from v3.plots import lines  # noqa: E402

from test_v3_borehole import PERIOD, TEKBOX_DAYS, BoreholeCase, sid  # noqa: E402
from test_v3_page import ALL_M9, CAMPBELL_M9, MAST_M9, TEKBOX_M9, text_of  # noqa: E402

NAME = generic_lines.NAME
CAMPBELL_DAYS = ("2026-09-19", "2026-09-23")


def titles(fig) -> list:
    """The panel titles (the row title annotations, top to bottom)."""
    return [a["text"] for a in fig["layout"].get("annotations", []) if a.get("name", "").startswith("row:")]


def traces(fig) -> list:
    """The line traces (the min/max bands have no meta)."""
    return [t for t in fig["data"] if t.get("meta")]


class MastCase(BoreholeCase):
    def mast_zoom(self, scope, relayout, view):
        """The Full zoom callback of the generic_lines card (``zoom_generic_lines``)."""
        cid = lambda part: {"card": NAME, "scope": scope, "part": part}  # noqa: E731
        outs = [(cid("graph"), "figure"), (cid("view"), "data")]
        outs += [(data.status_id(scope, p), "children") for p in ("message", "heading", "info")]
        outs += [(data.key_id(scope), "data")]
        key = next(k for k, cb in self.dash.callback_map.items()
                   if getattr(cb.get("callback"), "__name__", None) == f"zoom_{NAME}")
        payload = {
            "output": key,
            "outputs": [{"id": i, "property": p} for i, p in outs],
            "inputs": [{"id": cid("graph"), "property": "relayoutData", "value": relayout}],
            "changedPropIds": [f"{sid(cid('graph'))}.relayoutData"],
            "state": [{"id": cid("view"), "property": "data", "value": view}],
        }
        r = self.http.post("/app/nuki/v3/_dash-update-component", json=payload)
        if r.status_code == 204:
            return {}
        self.assertEqual(r.status_code, 200, r.get_data(as_text=True)[:800])
        return r.get_json()["response"]


class MastTabTest(MastCase):
    def test_tab_request(self):
        """the mast tab: the generic_lines card, an "installation" request (no extra daily); other or unknown kinds get the same fetcher"""
        model = self.model()
        content = self.show(model, MAST_M9)
        self.assertEqual(self.measurements(), [])        # building the tab: no request
        req = self.request_of(content, MAST_M9)
        self.assertEqual(req["fetch"], "installation")
        self.assertEqual(req["cards"], [NAME])
        self.assertIs(tabs.card(NAME), generic_lines)
        self.assertFalse(generic_lines.NEEDS_DAILY)
        self.assertEqual(tabs.fetcher_of(MAST_M9, "mast"), "installation")
        self.assertEqual(tabs.fetcher_of("X", "weather"), "installation")
        self.assertEqual(tabs.fetcher_of("X", None), "installation")
        self.assertEqual(tabs.fetcher_of("X", "borehole"), "installation")
        self.assertIsNone(tabs.fetcher_of(tabs.STATION))

    def test_daily_panels(self):
        """Daily, All loggers: one /daily request set of the mast installation; weather and inclination panels, all inclination angles in one panel, min/max bands, logger change markers"""
        model = self.model()
        self.open(model, MAST_M9)
        daily = self.measurements("daily")
        self.assertEqual(len(daily), len(api_client.daily_chunks(dt.date(2024, 10, 14), dt.date(2026, 9, 23), 3)))
        self.assertEqual(self.measurements("raw"), [])
        self.assertTrue(all(p.get("installation") == MAST_M9 and "deveui" not in p and "serial" not in p
                            for p in daily))
        part = self.part(MAST_M9, NAME)
        fig = part["figure"]
        names = titles(fig)
        for title in (v2_texts.ROW_AIR, v2_texts.ROW_HUMIDITY, v2_texts.ROW_PRESSURE, lines.PANEL_INCLINATION,
                      v2_texts.ROW_HEADING, v2_texts.ROW_SENSOR_TEMPERATURE):
            self.assertTrue(any(n.startswith(title) for n in names), (title, names))
        self.assertFalse(any(n.startswith(v2_texts.ROW_GROUND) for n in names))      # in the boreholes
        self.assertFalse(any(n.startswith(v2_texts.ROW_BATTERY) for n in names))     # health, no installation
        # the inclination panel: Pitch/Roll (Tekbox) and X/Y (Campbell) together
        incl = [t for t in traces(fig) if t["legendgroup"].split("|", 1)[0] == "inclination"]
        series = {t["meta"].split("|")[1] for t in incl}
        self.assertEqual(series, {"PitchAngle", "RollAngle", "XAngle", "YAngle"})
        self.assertEqual(len({t["yaxis"] for t in incl}), 1)
        self.assertTrue(any(t.get("fill") == "toself" for t in fig["data"]))          # the bands
        self.assertTrue(fig["layout"].get("shapes"))                                  # logger change
        self.assertEqual(part["view"]["mode"], "daily")
        self.assertEqual(part["view"]["scope"], MAST_M9)
        heading = text_of(self.load(self.request_of(self.show(model, MAST_M9), MAST_M9), MAST_M9)
                          [sid(data.status_id(MAST_M9, "heading"))]["children"])
        self.assertTrue(heading.startswith("Mast · "), heading)     # the model's prefix of the mast
        self.assertIn("All loggers", heading)

    def test_revisit(self):
        """back to the mast tab with the same controls: no request, the data store is left alone"""
        model = self.model()
        self.open(model, MAST_M9)
        self.open(model, "SIS2024-03")
        n = len(self.measurements())
        _, again = self.open(model, MAST_M9)
        self.assertEqual(len(self.measurements()), n)
        self.assertNotIn(sid(data.store_id(MAST_M9)), again)

    def test_single_logger(self):
        """a single logger narrows the mast request to that device; its panels only (the Tekbox: Pitch/Roll, no X/Y), no change markers"""
        model = self.model()
        self.open(model, MAST_M9, logger=TEKBOX_M9, period=TEKBOX_DAYS)
        params = self.measurements("daily")
        self.assertTrue(params)
        self.assertTrue(all(p.get("installation") == MAST_M9 and p.get("deveui") == "feedbeefcafe0001"
                            for p in params))
        fig = self.part(MAST_M9, NAME)["figure"]
        incl = {t["meta"].split("|")[1] for t in traces(fig) if t["legendgroup"].startswith("inclination")}
        self.assertEqual(incl, {"PitchAngle", "RollAngle"})
        self.assertFalse(fig["layout"].get("shapes"))
        # the Campbell: X/Y, no compass heading
        self.open(model, MAST_M9, logger=CAMPBELL_M9, period=CAMPBELL_DAYS)
        self.assertTrue(all(p.get("serial") == "12215" for p in self.measurements("daily")[len(params):]))
        fig = self.part(MAST_M9, NAME)["figure"]
        incl = {t["meta"].split("|")[1] for t in traces(fig) if t["legendgroup"].startswith("inclination")}
        self.assertEqual(incl, {"XAngle", "YAngle"})
        self.assertFalse(any(n.startswith(v2_texts.ROW_HEADING) for n in titles(fig)))

    def test_no_data(self):
        """a period without data at the mast: the card's empty figure, no view"""
        model = self.model()
        self.open(model, MAST_M9, period=("2025-01-01", "2025-01-31"))
        part = self.part(MAST_M9, NAME)
        self.assertIsNone(part["view"])
        self.assertIn(texts.GENERIC_NO_DATA, str(part["figure"]["layout"]))


class MastFullTest(MastCase):
    def test_full_requests(self):
        """Full: one /raw request of the mast's logger for the period (v2's request, no installation=), no /daily; one thinned line per series, no bands"""
        model = self.model()
        self.open(model, MAST_M9, period=TEKBOX_DAYS, mode="full")
        kinds = [path.rsplit("/", 1)[-1] for path, _ in self.server.requests if "/measurements/" in path]
        self.assertEqual(kinds, ["raw"])
        raw = self.measurements("raw")[0]
        self.assertEqual({k: v for k, v in raw.items() if k not in ("start", "end")}, {"deveui": "feedbeefcafe0001"})
        part = self.part(MAST_M9, NAME)
        self.assertEqual(part["view"]["mode"], "full")
        self.assertFalse(any(t.get("fill") == "toself" for t in part["figure"]["data"]))
        self.assertTrue(lines.PANEL_INCLINATION in " ".join(titles(part["figure"])))

    def test_zoom_refetch(self):
        """Full zoom on the mast card: /raw of the mast's logger for the window only (one request, no installation=), every trace patched by key; Daily zoom: no request"""
        model = self.model()
        self.open(model, MAST_M9, period=TEKBOX_DAYS, mode="full")
        view = self.part(MAST_M9, NAME)["view"]
        n = len(self.measurements())
        r = self.mast_zoom(MAST_M9, {"xaxis.range[0]": "2024-10-15 00:00:00", "xaxis.range[1]": "2024-10-16 00:00:00"},
                           view)
        self.assertEqual(len(self.measurements()), n + 1)
        raw = self.measurements("raw")[-1]
        self.assertEqual((raw["start"], raw["end"], raw.get("installation"), raw.get("deveui")),
                         ("2024-10-15T00:00:00Z", "2024-10-16T00:00:00Z", None, "feedbeefcafe0001"))
        patch = r[sid({"card": NAME, "scope": MAST_M9, "part": "graph"})]["figure"]
        xs = [op["params"]["value"] for op in patch["operations"] if op["location"][-1] == "x"]
        self.assertEqual(len(xs), len([k for k in view["keys"] if k is not None]))
        self.assertTrue(all(x and x[0] >= "2024-10-15" and x[-1] <= "2024-10-16T00:00:00" for x in xs))
        # Daily: the zoom is only recorded
        self.open(model, MAST_M9)
        daily_view = self.part(MAST_M9, NAME)["view"]
        n = len(self.measurements())
        r = self.mast_zoom(MAST_M9, {"xaxis.range": ["2026-09-20", "2026-09-21"]}, daily_view)
        self.assertEqual(len(self.measurements()), n)
        self.assertNotIn(sid({"card": NAME, "scope": MAST_M9, "part": "graph"}), r)

    def test_full_all_loggers_overlap_only(self):
        """Full, All loggers, the whole period: /raw for its last year (the whole year, not clipped to the logger's days: R14) from the logger that overlaps it only (the Campbell), no installation=; the mast's columns only"""
        model = self.model()
        self.open(model, MAST_M9, period=PERIOD, mode="full")
        raw = self.measurements("raw")
        self.assertEqual([{k: v for k, v in p.items() if k not in ("start", "end")} for p in raw],
                         [{"station": "NUKI-SIS-M9", "serial": "12215"}])
        self.assertEqual((raw[0]["start"], raw[0]["end"]), ("2025-09-24T00:00:00Z", "2026-09-23T23:59:59Z"))
        part = self.part(MAST_M9, NAME)
        joined = " ".join(titles(part["figure"]))
        self.assertNotIn("Battery", joined)
        self.assertNotIn("Ground", joined)

    def test_full_single_logger_is_v2_request(self):
        """Full with a single logger: exactly v2's /raw request of that logger (station+serial), the zoom too"""
        model = self.model()
        self.open(model, MAST_M9, logger=CAMPBELL_M9, period=CAMPBELL_DAYS, mode="full")
        n = len(self.measurements())
        self.client.raw(CAMPBELL_M9, dt.date(2026, 9, 19), dt.date(2026, 9, 23))
        v2 = self.measurements("raw")[-1]
        own = self.measurements("raw")[0]
        self.assertEqual(own, v2)
        self.assertNotIn("installation", own)
        view = self.part(MAST_M9, NAME)["view"]
        self.server.requests.clear()
        self.mast_zoom(MAST_M9, {"xaxis.range[0]": "2026-09-20 00:00:00", "xaxis.range[1]": "2026-09-21 00:00:00"}, view)
        self.assertEqual([{k: v for k, v in p.items() if k not in ("start", "end")} for p in self.measurements()],
                         [{"station": "NUKI-SIS-M9", "serial": "12215"}])
        self.assertGreater(n, 0)


class OtherKindTest(MastCase):
    def test_other_kind(self):
        """a synthetic installation of another kind ("weather"): the generic_lines card, the "installation" fetcher, its own panels"""
        model = copy.deepcopy(self.model())
        inst = tabs.find_installation(model, MAST_M9)
        inst["kind"] = "weather"
        content = self.show(model, MAST_M9)
        req = self.request_of(content, MAST_M9)
        self.assertEqual((req["fetch"], req["cards"]), ("installation", [NAME]))
        self.assertIn("Weather", text_of(content))
        self.load(req, MAST_M9)
        self.assertTrue(all(p.get("installation") == MAST_M9 for p in self.measurements()))
        self.assertIn(lines.PANEL_INCLINATION, " ".join(titles(self.part(MAST_M9, NAME)["figure"])))


if __name__ == "__main__":
    unittest.main()
