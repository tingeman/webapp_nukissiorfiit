"""Unit tests of the trumpet card (app/v3/cards/trumpet.py): its own data (PLAN_v3-trumpet.md T1:
the installation's whole daily record per logger choice, requested after the tab's own load,
none for a period, Daily/Full, zoom or pick change or a revisit) and its controls (T2: the
year slider with greyed incomplete years, the label, the Means / Daily extremes switch, the
"Show values" table, the size); driven over HTTP with Flask's test client against the stub
monitoring_db API (tests/fake_api.py), the clientside gates by their Python references
(trumpet.gate, trumpet.revisit), as test_v3_borehole.py does for the tab's loader. The
drawing's JS is checked by its strings here (the part it reads is checked in full). Fixture data: tests/fixtures/make_fixtures.py (Mast 9: borehole SIS2024-03
recorded by the Tekbox 2024-10-14..18). Each test's docstring is its name in the test output
("unit: v3_trumpet: <docstring>")."""
import datetime as dt
import json
import unittest
from unittest import mock

import numpy as np

from support import config  # noqa: F401  (sets up sys.path and the settings)

from v2 import api_client, texts as v2_texts  # noqa: E402
from v3 import texts  # noqa: E402
from v3.cards import data, gt_timeseries, trumpet  # noqa: E402

from test_v3_borehole import TEKBOX_DAYS  # noqa: E402
from test_v3_compare import AIR, CompareCase  # noqa: E402
from test_v3_page import ALL_M9, TEKBOX_M9, components  # noqa: E402

BH = "SIS2024-03"


def today() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


class TrumpetCase(CompareCase):
    def first_day(self, model, scope=BH) -> dt.date:
        """The installation's first measurement: the earliest "first" of its loggers."""
        return min(dt.date.fromisoformat(d["first"][:10]) for d in model["devices"]
                   if scope in d.get("installations") or [])


class LoadTest(TrumpetCase):
    def test_after_tab_load(self):
        """the trumpet waits for the tab's own load (the new content's gate: "wait", no request), then, on the tab store's change, one /daily request set with installation= from the installation's first measurement to today, after the tab's requests"""
        model = self.model()
        req = self.request_of(self.show(model, BH), BH)
        self.assertEqual(self.trumpet_revisit(BH, req), ("wait", None))     # no tab data yet
        self.assertEqual(self.measurements(), [])
        self.load(req, BH)                                                   # the tab's load lands
        n_tab = len(self.measurements())
        self.assertGreater(n_tab, 0)
        status, go = self.trumpet_gate(BH)
        self.assertEqual(status, "load")
        self.assertEqual({k: go[k] for k in ("key", "scope", "logger", "station")},
                         {"key": [BH, ALL_M9], "scope": BH, "logger": ALL_M9, "station": model["station"]})
        self.assertEqual(set(go["devices"][0]), set(trumpet.DEVICE_FIELDS))
        self.run_trumpet(go, BH)
        first = self.first_day(model)
        self.assertEqual(first, dt.date(2024, 10, 14))
        own = self.measurements()[n_tab:]                                    # after the tab's requests
        self.assertEqual(own, self.trumpet_made)
        chunks = api_client.daily_chunks(first, today(), 3)
        self.assertEqual([p["start"] for p in own], [c[0] for c in chunks])
        self.assertEqual(own[0]["start"], "2024-10-14T00:00:00Z")
        self.assertEqual(own[-1]["end"][:10], today().isoformat())
        self.assertTrue(all(p["installation"] == BH and "deveui" not in p and "serial" not in p for p in own))
        self.assertEqual([path.rsplit("/", 1)[-1] for path, _ in self.server.requests
                          if "/measurements/" in path][n_tab:], ["daily"] * len(chunks))
        self.assertEqual(self.trumpet_keys[BH], {"key": [BH, ALL_M9], "pending": None})

    def test_full_last(self):
        """Full mode: the trumpet's /daily comes after the tab's /raw and its /daily for the profile, and covers the whole record, not the loaded year"""
        model = self.model()
        self.open_trumpet(model, BH, period=TEKBOX_DAYS, mode="full")
        kinds = [path.rsplit("/", 1)[-1] for path, _ in self.server.requests if "/measurements/" in path]
        self.assertEqual(kinds[:2], ["raw", "daily"])
        self.assertEqual(kinds[2:], ["daily"] * len(api_client.daily_chunks(self.first_day(model), today(), 3)))
        self.assertEqual(self.measurements()[2:], self.trumpet_made)
        self.assertEqual(self.trumpet_made[-1]["installation"], BH)
        self.assertEqual(self.trumpet_made[-1]["end"][:10], today().isoformat())

    def test_part(self):
        """the card's part: every hydrological year with data (here 2024, 5 days: incomplete), the default the latest, the slider's marks (greyed), figures, labels and tables of both modes, no "needs a whole year" note"""
        model = self.model()
        self.open_trumpet(model, BH)
        store = self.trumpet_stores[BH]
        self.assertEqual(store["key"], [BH, ALL_M9])
        self.assertTrue(store["rev"])
        part = store["part"]
        self.assertIsNone(part["note"])
        self.assertEqual(part["years"], [2024])
        self.assertEqual(part["default"], 2024)
        self.assertEqual((part["min"], part["max"]), (2024, 2024))
        self.assertEqual(part["marks"], {"2024": {"label": "2024", "style": trumpet.INCOMPLETE_MARK}})
        self.assertEqual(set(part["figures"]), {"means", "extremes"})
        fig = part["figures"]["means"]["2024"]
        self.assertEqual([t["name"] for t in fig["data"]], ["Maximum", "Minimum", "Average"])
        self.assertEqual(len(fig["data"][0]["y"]), 3)               # three depths
        self.assertIn(BH, fig["layout"]["legend"]["title"]["text"])
        for mode in trumpet.MODES:
            label = part["labels"][mode]["2024"]
            self.assertEqual(label["period"], "2024–2025")
            self.assertRegex(label["incomplete"], r"^incomplete: [0-9–]+ % of the days$")
            table = part["tables"][mode]["2024"]
            self.assertEqual(table["title"], "2024–2025 · " + trumpet.MODE_NAMES[mode])
            self.assertEqual([r[0] for r in table["rows"]], ["0.1", "0.25", "0.5"])
            self.assertTrue(all(len(r) == 5 for r in table["rows"]))
        self.assertNotIn("options", part)
        self.assertNotIn("trumpets", part)
        self.assertFalse(hasattr(texts, "TRUMPET_NO_YEAR"))
        self.assertNotIn(trumpet.NAME, self.stores[BH]["parts"])     # nothing in the tab store
        self.assertLess(len(json.dumps(store)), 60_000)

    def test_all_years(self):
        """trumpet_part over a record of 2023-08-01..2025-09-30: all three hydrological years selectable (2025 only two months), the default the latest complete one (2024)"""
        days = np.arange(np.datetime64("2023-08-01"), np.datetime64("2025-10-01"))
        selected = []
        for n, z in enumerate((-0.5, -1.0, -2.0)):
            t = np.arange(len(days))
            mean = -2.0 - n + (3.0 - n) * np.sin(2 * np.pi * t / 365.0)
            s = api_client.DailySeries({"key": f"k{n}", "timeseries_name": "GroundTemperature", "relative_z": z,
                                        "unit": "C"}, days, mean, mean - 0.2, mean + 0.2, np.full(len(days), 8))
            selected.append(api_client.Selected(f"k{n}", f"{z} m", "C", s))
        part = trumpet.trumpet_part(selected, "B1")
        self.assertEqual(part["years"], [2023, 2024, 2025])
        self.assertEqual(sorted(part["marks"]), ["2023", "2024", "2025"])
        self.assertEqual([m["style"] for m in part["marks"].values()], [{}, {}, trumpet.INCOMPLETE_MARK])
        self.assertEqual(part["default"], 2024)
        self.assertEqual((part["min"], part["max"]), (2023, 2025))
        self.assertEqual(set(part["figures"]["means"]), {"2023", "2024", "2025"})
        self.assertEqual(set(part["figures"]["extremes"]), {"2023", "2024", "2025"})
        self.assertIn("B1", part["figures"]["means"]["2024"]["layout"]["legend"]["title"]["text"])
        self.assertEqual(trumpet.trumpet_part([], "B1"), {"note": texts.TRUMPET_NO_DATA})

    def test_no_first_day(self):
        """an installation none of the request's loggers recorded: the no-data note, no request"""
        store, key = trumpet.load_outputs(self.client, {"key": ["X", ALL_M9], "scope": "X", "station": "S",
                                                        "logger": ALL_M9, "devices": []})
        self.assertEqual(store["part"], {"note": texts.TRUMPET_NO_DATA})
        self.assertEqual(key, {"key": ["X", ALL_M9], "pending": None})
        self.assertEqual(self.measurements(), [])

    def test_answer_lands_elsewhere(self):
        """the tab's load lands while another tab is shown: the gate and the loader use only the stores outside the tab content and the page's model, so the trumpet still loads"""
        model = self.model()
        req = self.request_of(self.show(model, BH), BH)
        self.load(req, BH)
        self.show(model, "SIS2026-02")                  # the user has moved on
        status, go = self.trumpet_gate(BH)
        self.assertEqual(status, "load")
        self.run_trumpet(go, BH)
        self.assertEqual(self.trumpet_stores[BH]["part"]["years"], [2024])


class RefetchTest(TrumpetCase):
    def test_no_refetch(self):
        """no trumpet request (the gates keep it, no call to the server) for another period, Full, a zoom, a comparison pick or a revisit of the tab"""
        model = self.model()
        self.open_trumpet(model, BH)
        rev = self.trumpet_stores[BH]["rev"]
        n = len(self.trumpet_made)
        self.assertGreater(n, 0)
        self.assertEqual(self.open_trumpet(model, BH, period=TEKBOX_DAYS)[1], "kept")       # period
        self.assertEqual(self.open_trumpet(model, BH, period=TEKBOX_DAYS, mode="full")[1], "kept")
        view = self.part(BH, gt_timeseries.NAME)["view"]
        self.zoom(BH, {"xaxis.range[0]": "2024-10-15 00:00:00", "xaxis.range[1]": "2024-10-16 00:00:00"}, view)
        self.assertEqual(self.trumpet_gate(BH)[0], "kept")
        self.open_trumpet(model, BH)                                     # Daily again
        self.pick(BH, gt_timeseries.NAME, [AIR], req=self.tab_requests[BH])     # patches the tab store
        self.assertEqual(self.trumpet_gate(BH), ("kept", None))
        n_all = len(self.measurements())
        self.assertEqual(self.open_trumpet(model, BH)[1], "kept")        # a revisit: no request at all
        self.assertEqual(len(self.measurements()), n_all)
        self.assertEqual(len(self.trumpet_made), n)
        self.assertEqual(self.trumpet_stores[BH]["rev"], rev)

    def test_logger_change(self):
        """another logger choice makes one new request set (narrowed to the single logger: deveui), and so does going back; a mast change (new, empty stores) makes one too"""
        model = self.model()
        self.open_trumpet(model, BH)
        n = len(self.trumpet_made)
        _, status = self.open_trumpet(model, BH, logger=TEKBOX_M9)
        self.assertEqual(status, "load")
        new = self.trumpet_made[n:]
        self.assertEqual(len(new), n)
        self.assertTrue(all(p["installation"] == BH and p.get("deveui") == "feedbeefcafe0001" for p in new))
        self.assertEqual(self.trumpet_stores[BH]["key"], [BH, TEKBOX_M9])
        self.assertEqual(self.open_trumpet(model, BH, logger=ALL_M9)[1], "load")
        self.assertEqual(len(self.trumpet_made), 3 * n)
        for stores in (self.stores, self.key_state, self.trumpet_stores, self.trumpet_keys):
            stores.clear()                                               # a mast change: new stores
        self.assertEqual(self.open_trumpet(model, BH)[1], "load")
        self.assertEqual(len(self.trumpet_made), 4 * n)

    def test_pending(self):
        """switching away and back while the trumpet loads: neither gate passes the same request again until the load answers (or PENDING_SECONDS have passed); the answer clears the mark"""
        model = self.model()
        req, _ = self.open(model, BH)
        t = 1_000_000.0
        status, go = self.trumpet_gate(BH, now_ms=t)
        self.assertEqual(status, "load")
        self.assertEqual(self.trumpet_keys[BH]["pending"]["t"], t)
        self.assertEqual(self.trumpet_revisit(BH, req, now_ms=t + 1000), ("pending", None))     # back
        self.assertEqual(self.trumpet_gate(BH, now_ms=t + 1000), ("pending", None))
        self.assertEqual(self.trumpet_gate(BH, now_ms=t + data.PENDING_SECONDS * 1000 + 1)[0], "load")
        self.run_trumpet(go, BH)
        self.assertIsNone(self.trumpet_keys[BH]["pending"])
        self.assertEqual(self.trumpet_gate(BH)[0], "kept")
        self.assertIn(str(data.PENDING_SECONDS * 1000), trumpet.GATE_JS)
        self.assertIn(str(data.PENDING_SECONDS * 1000), trumpet.REVISIT_JS)

    def test_no_logger(self):
        """a tab key without a logger: nothing to load (gate "none"); trumpet_key is the tab key's scope and logger"""
        self.assertEqual(trumpet.gate({"key": [BH, None, None, None, "daily"]}, None, None, 0)[0], "none")
        self.assertEqual(trumpet.gate(None, None, None, 0)[0], "none")
        self.assertEqual(trumpet.trumpet_key([BH, ALL_M9, "2024-10-14", "2026-09-23", "daily"]), [BH, ALL_M9])


class ErrorTest(TrumpetCase):
    def test_api_error(self):
        """an API error: the card's error note (under the request's key, so it shows), the key store's key None, so the next visit retries and loads"""
        model = self.model()
        self.open(model, BH)
        _, go = self.trumpet_gate(BH)
        with mock.patch.object(self.client, "installation_daily",
                               side_effect=api_client.ApiError(v2_texts.API_INVALID, "test")):
            self.run_trumpet(go, BH)
        self.assertEqual(self.trumpet_stores[BH]["key"], [BH, ALL_M9])
        self.assertEqual(self.trumpet_part(BH), {"note": texts.TRUMPET_ERROR.format(reason=v2_texts.API_INVALID)})
        self.assertEqual(self.trumpet_keys[BH], {"key": None, "pending": None})
        self.assertEqual(self.trumpet_made, [])
        self.assertEqual(self.open_trumpet(model, BH)[1], "load")       # the next visit retries
        self.assertEqual(self.trumpet_part(BH)["years"], [2024])

    def test_unexpected_error(self):
        """any other exception: logged once (ERROR), the card's error note without a traceback, the next trigger retries"""
        model = self.model()
        self.open(model, BH)
        _, go = self.trumpet_gate(BH)
        with mock.patch.object(trumpet.tr, "trumpets", side_effect=RuntimeError("boom")), \
                self.assertLogs("nuki.v3", "ERROR") as logs:
            self.run_trumpet(go, BH)
        self.assertEqual(len([r for r in logs.records if r.levelname == "ERROR"]), 1)
        note = self.trumpet_part(BH)["note"]
        self.assertEqual(note, texts.TRUMPET_ERROR.format(reason=v2_texts.UNEXPECTED))
        self.assertNotIn("boom", note)
        self.assertIsNone(self.trumpet_keys[BH]["key"])
        self.assertEqual(self.trumpet_gate(BH)[0], "load")


def synthetic(days, gap=None) -> list:
    """Ground temperature Selected items (0.5, 1 and 2 m) over ``days``; ``gap`` (a slice): days
    without the deepest sensor's values."""
    selected = []
    for n, z in enumerate((-0.5, -1.0, -2.0)):
        t = np.arange(len(days))
        mean = -2.0 - n + (3.0 - n) * np.sin(2 * np.pi * t / 365.0)
        if n == 2 and gap is not None:
            mean = mean.copy()
            mean[gap] = np.nan
        count = np.where(np.isnan(mean), 0, 8)
        s = api_client.DailySeries({"key": f"k{n}", "timeseries_name": "GroundTemperature", "relative_z": z,
                                    "unit": "C"}, days, mean, mean - 0.2, mean + 0.2, count)
        selected.append(api_client.Selected(f"k{n}", f"{z} m", "C", s))
    return selected


def trumpet_dict(year=2024, complete=True, valid_days=(365, 300), mode="means") -> dict:
    """A v2.trumpet.trumpet() dict of two depths."""
    return {"year": year, "period": f"{year}-{year + 1}", "mode": mode, "days_in_year": 365,
            "depths": [0.5, 10.0], "max": [3.456, -1.0], "min": [-12.0, -2.004], "mean": [-4.5, None],
            "valid_days": list(valid_days), "coverage": [v / 365 for v in valid_days], "complete": complete,
            "alt": None, "zaa": None}


class ControlsTest(TrumpetCase):
    def test_year_marks(self):
        """year_marks (webapp_grl_tsp's): a mark per year with data, labels thinned to at most MAX_YEAR_LABELS (the last always labelled), the years incomplete in "means" mode grey and italic whatever the mode shown"""
        years = list(range(2000, 2030))           # 30 years: every 3rd labelled
        t = {"years": years, "means": {str(y): {"complete": y % 2 == 0} for y in years},
             "extremes": {str(y): {"complete": True} for y in years}}
        marks = trumpet.year_marks(t)
        self.assertEqual(list(marks), [str(y) for y in years])
        labelled = [y for y in years if marks[str(y)]["label"]]
        self.assertLessEqual(len(labelled), trumpet.MAX_YEAR_LABELS + 1)
        self.assertEqual(labelled[:3], [2000, 2003, 2006])
        self.assertEqual(labelled[-1], 2029)
        self.assertEqual(marks["2001"]["style"], {"color": "#adb5bd", "fontStyle": "italic"})
        self.assertEqual(marks["2002"]["style"], {})
        few = trumpet.year_marks({"years": [2024, 2025], "means": {"2024": {"complete": True},
                                                                  "2025": {"complete": False}}})
        self.assertEqual(few, {"2024": {"label": "2024", "style": {}},
                               "2025": {"label": "2025", "style": trumpet.INCOMPLETE_MARK}})

    def test_year_label(self):
        """the label under the slider: the period "2024–2025"; an incomplete year adds "incomplete: N % of the days" (one value, or the range over the depths)"""
        self.assertEqual(trumpet.year_label(trumpet_dict()), {"period": "2024–2025", "incomplete": None})
        self.assertEqual(trumpet.year_label(trumpet_dict(complete=False, valid_days=(314, 314))),
                         {"period": "2024–2025", "incomplete": "incomplete: 86 % of the days"})
        self.assertEqual(trumpet.year_label(trumpet_dict(complete=False, valid_days=(18, 135)))["incomplete"],
                         "incomplete: 5–37 % of the days")
        self.assertEqual(texts.TRUMPET_INCOMPLETE.format(coverage="86"), "incomplete: 86 % of the days")

    def test_year_table(self):
        """the table (webapp_grl_tsp's): depth, max, min, mean (2 decimals, blank for none), valid days; the title the period and the mode; a year without values: no rows (the browser shows TRUMPET_TABLE_EMPTY)"""
        t = trumpet.year_table(trumpet_dict(), "means")
        self.assertEqual(t, {"title": "2024–2025 · Daily means",
                             "rows": [["0.5", "3.46", "-12.00", "-4.50", "365"], ["10", "-1.00", "-2.00", "", "300"]]})
        self.assertEqual(trumpet.year_table(trumpet_dict(mode="extremes"), "extremes")["title"],
                         "2024–2025 · Daily extremes")
        empty = dict(trumpet_dict(), depths=[], max=[], min=[], mean=[], valid_days=[])
        self.assertEqual(trumpet.year_table(empty, "means")["rows"], [])
        self.assertEqual(trumpet.TABLE_HEAD, ["Depth [m]", "Max [°C]", "Min [°C]", "Mean [°C]", "Valid days"])

    def test_modes(self):
        """both modes over a record with a 30-day gap in 2023: the extremes span the means; the valid days count the gap; labels and tables per mode"""
        days = np.arange(np.datetime64("2023-08-01"), np.datetime64("2025-10-01"))
        part = trumpet.trumpet_part(synthetic(days, gap=slice(100, 130)), "B1")
        for y in ("2023", "2024"):
            means, extremes = (part["tables"][m][y]["rows"] for m in ("means", "extremes"))
            self.assertEqual([r[0] for r in means], [r[0] for r in extremes])
            for rm, rx in zip(means, extremes):
                self.assertGreaterEqual(float(rx[1]), float(rm[1]))      # max
                self.assertLessEqual(float(rx[2]), float(rm[2]))         # min
        self.assertEqual(part["tables"]["means"]["2023"]["rows"][2][4], "336")     # 366 - 30 days
        self.assertIsNone(part["labels"]["means"]["2023"]["incomplete"])            # 336/366 >= 90 %
        self.assertEqual(part["labels"]["means"]["2025"]["incomplete"], "incomplete: 17 % of the days")
        self.assertEqual(part["labels"]["extremes"]["2025"]["incomplete"], "incomplete: 17 % of the days")
        self.assertNotEqual(part["figures"]["means"]["2024"], part["figures"]["extremes"]["2024"])
        self.assertLess(len(json.dumps(part)), 40_000)

    def test_layout(self):
        """the card: TSP's slider (step None: only the years; no track; mouseup), the label under it, the Means / Daily extremes switch (means), the plot 600 px tall and at most 750 px wide, the "Show values" fold (closed) under it"""
        from v3.plots import SQUARE_HEIGHT, SQUARE_MAX_WIDTH
        card = trumpet.layout(BH).to_plotly_json()
        by_id = {json.dumps(c["props"]["id"], sort_keys=True): c for c in components(json.loads(
            json.dumps(card, default=lambda o: o.to_plotly_json()))) if c["props"].get("id") is not None}
        part = lambda name: by_id[json.dumps({"card": "trumpet", "part": name, "scope": BH}, sort_keys=True)]  # noqa: E731
        slider = part("year")["props"]
        self.assertEqual(part("year")["type"], "Slider")
        self.assertEqual((slider["step"], slider["included"], slider["updatemode"], slider["allow_direct_input"]),
                         (None, False, "mouseup", False))
        mode = part("mode")["props"]
        self.assertEqual(mode["value"], "means")
        self.assertEqual(mode["options"], [{"label": "Daily means", "value": "means"},
                                           {"label": "Daily extremes", "value": "extremes"}])
        self.assertEqual(part("graph")["props"]["style"], {"height": "600px", "maxWidth": "750px"})
        self.assertEqual((SQUARE_HEIGHT, SQUARE_MAX_WIDTH), (600, 750))
        self.assertLessEqual(SQUARE_HEIGHT / SQUARE_MAX_WIDTH, 1.2)
        self.assertGreaterEqual(SQUARE_HEIGHT / SQUARE_MAX_WIDTH, 0.8)
        self.assertIn(json.dumps({"card": "trumpet", "part": "label", "scope": BH}, sort_keys=True), by_id)
        folds = [c for c in components(json.loads(json.dumps(card, default=lambda o: o.to_plotly_json())))
                 if c["type"] == "Details"]
        self.assertEqual(len(folds), 1)
        self.assertNotIn("open", folds[0]["props"])                 # closed: the browser's own toggle
        self.assertEqual(folds[0]["props"]["children"][0]["props"]["children"], texts.VALUES_SHOW)
        self.assertEqual(folds[0]["props"]["children"][1]["props"]["id"], {"card": "trumpet", "scope": BH, "part": "table"})


class DrawTest(TrumpetCase):
    def test_clientside(self):
        """the drawing: the copy from the trumpet store (once per load, "drawn"; loading while its key is another) sets the slider and the mode; the year and mode draw the figure, label and table of the part; the key in JS is [scope, logger] as trumpet_key; the loader is a server callback on the load store"""
        self.assertIn("[req.scope, req.logger]", trumpet.COPY_JS)
        self.assertIn("[req.scope, req.logger]", trumpet.DRAW_JS)
        self.assertIn("[tk[0], tk[1]]", trumpet.GATE_JS)
        self.assertIn("rev === drawn", trumpet.COPY_JS)
        self.assertIn(json.dumps(texts.CARD_LOADING), trumpet.COPY_JS)
        self.assertIn("return [part.min, part.max, part.marks, kept ? view.year : part.default, mode, part.note, {}, rev]",
                      trumpet.COPY_JS)
        for name in ("figures", "labels", "tables"):
            self.assertIn(f"(part.{name}[mode] || {{}})[y]", trumpet.DRAW_JS)
        self.assertIn('var MODES = ["means", "extremes"], DEFAULT_MODE = "means"', trumpet.DRAW_JS)
        self.assertIn("function valuesTable(title, head, rows, empty)", trumpet.DRAW_JS)
        self.assertIn(json.dumps(trumpet.TABLE_HEAD), trumpet.DRAW_JS)
        self.assertIn(json.dumps(texts.TRUMPET_TABLE_EMPTY), trumpet.DRAW_JS)
        self.assertIn("{rev: tstore.rev, year: Number(year), mode: mode}", trumpet.DRAW_JS)
        self.assertIn("'text-muted'", trumpet.DRAW_JS)
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        loaders = [d for d in deps if not d.get("clientside_function") and '"card":"trumpet-load"' in
                   " ".join(i["id"] for i in d["inputs"])]
        self.assertEqual(len(loaders), 1)
        self.assertTrue(loaders[0]["prevent_initial_call"])
        self.assertTrue(loaders[0]["output"].startswith('..{"card":"trumpet-store"'))

    def test_registered(self):
        """the copy: Input the trumpet store, State the request, "drawn" and the view store, Outputs the slider (min, max, marks, value), the mode, note, body, "drawn"; the drawing: Inputs year, mode and "drawn" (a new load draws even with the same year and mode), Outputs graph, label, table and the view store, prevent_initial_call"""
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        cid = lambda part: json.dumps({"card": "trumpet", "part": part, "scope": ["MATCH"]}, separators=(",", ":"))  # noqa: E731
        sid_ = lambda card: json.dumps({"card": card, "scope": ["MATCH"]}, separators=(",", ":"))  # noqa: E731
        copy = [d for d in deps if d.get("clientside_function") and cid("drawn") + ".data" in d["output"]
                and any(i["id"] == sid_("trumpet-store") for i in d["inputs"])]
        self.assertEqual(len(copy), 1)
        self.assertEqual(copy[0]["output"], "..{}...{}...{}...{}...{}...{}...{}...{}..".format(
            cid("year") + ".min", cid("year") + ".max", cid("year") + ".marks", cid("year") + ".value",
            cid("mode") + ".value", cid("note") + ".children", cid("body") + ".style", cid("drawn") + ".data"))
        self.assertEqual([s["id"] for s in copy[0]["state"]],
                         [sid_("tab-request"), cid("drawn"), sid_("trumpet-view")])
        draw = [d for d in deps if d.get("clientside_function") and sid_("trumpet-view") + ".data" in d["output"]]
        self.assertEqual(len(draw), 1)
        self.assertEqual(draw[0]["output"], "..{}...{}...{}...{}..".format(
            cid("graph") + ".figure", cid("label") + ".children", cid("table") + ".children",
            sid_("trumpet-view") + ".data"))
        self.assertEqual([(i["id"], i["property"]) for i in draw[0]["inputs"]],
                         [(cid("year"), "value"), (cid("mode"), "value"), (cid("drawn"), "data")])
        self.assertEqual([s["id"] for s in draw[0]["state"]], [sid_("trumpet-store"), sid_("tab-request")])
        self.assertTrue(draw[0]["prevent_initial_call"])
        self.assertEqual(trumpet.view_id(BH), {"card": "trumpet-view", "scope": BH})
        self.assertEqual([s.id for s in trumpet.tab_stores(BH)],
                         [trumpet.store_id(BH), trumpet.key_id(BH), trumpet.load_id(BH), trumpet.view_id(BH)])


if __name__ == "__main__":
    unittest.main()
