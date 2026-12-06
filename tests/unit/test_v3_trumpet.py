"""Unit tests of the trumpet card's own data (PLAN_v3-trumpet.md T1, app/v3/cards/trumpet.py):
the installation's whole daily record per logger choice, requested after the tab's own load,
none for a period, Daily/Full, zoom or pick change or a revisit; driven over HTTP with Flask's
test client against the stub monitoring_db API (tests/fake_api.py), the clientside gates by
their Python references (trumpet.gate, trumpet.revisit), as test_v3_borehole.py does for the
tab's loader. Fixture data: tests/fixtures/make_fixtures.py (Mast 9: borehole SIS2024-03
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
from test_v3_page import ALL_M9, TEKBOX_M9  # noqa: E402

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
        """the card's part: every hydrological year with data (here 2024, 5 days: incomplete), the default the latest, figures of both modes, no "needs a whole year" note"""
        model = self.model()
        self.open_trumpet(model, BH)
        store = self.trumpet_stores[BH]
        self.assertEqual(store["key"], [BH, ALL_M9])
        self.assertTrue(store["rev"])
        part = store["part"]
        self.assertIsNone(part["note"])
        self.assertEqual(part["years"], [2024])
        self.assertEqual(part["default"], 2024)
        self.assertEqual(part["options"], [{"label": "2024–2025", "value": 2024}])
        self.assertEqual(set(part["figures"]), {"means", "extremes"})
        fig = part["figures"]["means"]["2024"]
        self.assertEqual([t["name"] for t in fig["data"]], ["Maximum", "Minimum", "Average"])
        self.assertEqual(len(fig["data"][0]["y"]), 3)               # three depths
        self.assertIn(BH, fig["layout"]["legend"]["title"]["text"])
        self.assertFalse(part["trumpets"]["means"]["2024"]["complete"])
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
        self.assertEqual([o["value"] for o in part["options"]], [2023, 2024, 2025])
        self.assertEqual(part["default"], 2024)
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


class DrawTest(TrumpetCase):
    def test_clientside(self):
        """the drawing: the copy from the trumpet store (once per load, "drawn"; loading while its key is another), the year draws the "means" figure; the key in JS is [scope, logger] as trumpet_key; the loader is a server callback on the load store"""
        self.assertIn("[req.scope, req.logger]", trumpet.COPY_JS)
        self.assertIn("[req.scope, req.logger]", trumpet.DRAW_JS)
        self.assertIn("[tk[0], tk[1]]", trumpet.GATE_JS)
        self.assertIn("rev === drawn", trumpet.COPY_JS)
        self.assertIn(json.dumps(texts.CARD_LOADING), trumpet.COPY_JS)
        self.assertIn('part.figures["means"]', trumpet.DRAW_JS)
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        loaders = [d for d in deps if not d.get("clientside_function") and '"card":"trumpet-load"' in
                   " ".join(i["id"] for i in d["inputs"])]
        self.assertEqual(len(loaders), 1)
        self.assertTrue(loaders[0]["prevent_initial_call"])
        self.assertTrue(loaders[0]["output"].startswith('..{"card":"trumpet-store"'))


if __name__ == "__main__":
    unittest.main()
