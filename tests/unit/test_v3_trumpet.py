"""Unit tests of the trumpet card (app/v3/cards/trumpet.py): its own data (PLAN_v3-trumpet.md T1:
the installation's whole daily record per logger choice, requested after the tab's own load,
none for a period, Daily/Full, zoom or pick change or a revisit) and its controls (T2: the
year slider with greyed incomplete years, the info line (T6: source, record, year), the Means / Daily extremes switch, the
"Show values" table, the size) and the year band in the time series (T3: ``time_band``,
``gt_timeseries.marks``, the Python references of the browser's ``BAND_FN`` / ``MARKS_JS``);
driven over HTTP with Flask's test client against the stub
monitoring_db API (tests/fake_api.py), the clientside gates by their Python references
(trumpet.gate, trumpet.revisit), as test_v3_borehole.py does for the tab's loader. The
drawing's JS is checked by its strings here (the part it reads is checked in full). Fixture data: tests/fixtures/make_fixtures.py (Mast 9: borehole SIS2024-03
recorded by the Tekbox 2024-10-14..18). Each test's docstring is its name in the test output
("unit: v3_trumpet: <docstring>")."""
import datetime as dt
import json
import re
import unittest
from unittest import mock

import numpy as np
from dash import no_update

from support import config  # noqa: F401  (sets up sys.path and the settings)

from v2 import api_client, figures, join, texts as v2_texts  # noqa: E402
from v2 import profile as v2_profile  # noqa: E402
from v3 import texts  # noqa: E402
from v3.cards import data, gt_profile, gt_timeseries, trumpet  # noqa: E402
from v3.plots import trumpet as tr  # noqa: E402

from test_v3_borehole import TEKBOX_DAYS, sid  # noqa: E402
from test_v3_compare import AIR, CompareCase, apply_patch  # noqa: E402
from test_v3_page import ALL_M9, TEKBOX_M9, components  # noqa: E402

BH = "SIS2024-03"


def today() -> dt.date:
    return dt.datetime.now(dt.timezone.utc).date()


class TrumpetCase(CompareCase):
    def first_day(self, model, scope=BH) -> dt.date:
        """The installation's first measurement: the earliest first measurement there of its
        loggers (the devices' "firsts")."""
        return min(dt.date.fromisoformat(d["firsts"][scope][:10]) for d in model["devices"]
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
        loggers = "; ".join(join.short_label(d) for d in model["devices"] if BH in d["installations"])
        for mode in trumpet.MODES:
            label = part["labels"][mode]["2024"]       # the info line under the plot (T6)
            self.assertRegex(label, "^Borehole SIS2024-03 · All loggers: " + re.escape(loggers)
                             + r"( \(joined by depth\))? · daily data 2024-10-14 to 2024-10-18 · "
                             + "hydrological year 2024–2025 \\(1 August to 31 July\\), daily "
                             + {"means": "means", "extremes": "extremes"}[mode]
                             + " · incomplete: [0-9–]+ % of the days$")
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

    def test_first_day(self):
        """first_day: a logger's first measurement at the installation (its "firsts" entry), not its device-wide "first" (it recorded elsewhere earlier); "first" without a "firsts" entry; a logger with neither is unknown ("last" is no first day); none known: the no-data note, no request"""
        def dev(value, first, firsts=None, installations=(BH,)):
            d = {"value": value, "first": first, "last": "2026-01-01T00:00:00Z", "installations": list(installations)}
            return d if firsts is None else dict(d, firsts=firsts)
        a = dev("a", "2020-05-01T00:00:00Z", {BH: "2023-09-10T06:00:00Z", "OTHER": "2020-05-01T00:00:00Z"},
                (BH, "OTHER"))
        b = dev("b", "2024-02-01T00:00:00Z")
        c = dev("c", None)
        other = dev("o", "2019-01-01T00:00:00Z", {"OTHER": "2019-01-01T00:00:00Z"}, ("OTHER",))
        src = {"scope": BH, "devices": [a, b, c, other]}
        self.assertEqual(trumpet.first_day(src, None), dt.date(2023, 9, 10))
        self.assertEqual(trumpet.first_day(src, "a"), dt.date(2023, 9, 10))
        self.assertEqual(trumpet.first_day(src, "b"), dt.date(2024, 2, 1))
        self.assertIsNone(trumpet.first_day(src, "c"))
        self.assertIsNone(trumpet.first_day({"scope": BH, "devices": [c]}, None))
        b_old = {k: v for k, v in b.items() if k != "installations"}
        self.assertEqual(trumpet.first_day({"scope": BH, "devices": [b_old]}, None),
                         dt.date(2024, 2, 1))           # no device lists installations: all count
        store, key = trumpet.load_outputs(self.client, {"key": [BH, "c"], "scope": BH, "station": "S",
                                                        "logger": "c", "devices": [c]})
        self.assertEqual(store["part"], {"note": texts.TRUMPET_NO_DATA})
        self.assertEqual(self.measurements(), [])

    def test_first_at_installation(self):
        """a logger that recorded elsewhere before (its device-wide "first" earlier): the trumpet's request starts at its first measurement at the installation; its request carries the devices with their "firsts" entries"""
        model = self.model()
        tekbox = next(d for d in model["devices"] if d["value"] == TEKBOX_M9)
        self.assertEqual(tekbox["firsts"][BH], "2024-10-14T00:00:00Z")
        tekbox["first"] = "2019-06-01T00:00:00Z"        # as if it had recorded another station first
        req = self.request_of(self.show(model, BH, logger=TEKBOX_M9), BH)
        self.load(req, BH)
        status, go = self.trumpet_gate(BH)
        self.assertEqual(status, "load")
        self.assertEqual(next(d for d in go["devices"] if d["value"] == TEKBOX_M9)["firsts"], tekbox["firsts"])
        self.run_trumpet(go, BH)
        self.assertEqual(self.trumpet_made[0]["start"], "2024-10-14T00:00:00Z")
        self.assertEqual(len(self.trumpet_made), len(api_client.daily_chunks(dt.date(2024, 10, 14), today(), 3)))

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

    def back_during_other_load(self, model, other=TEKBOX_M9):
        """Logger A (All loggers, loaded) -> B (``other``: its tab load lands, its trumpet load
        starts) -> back to A (its tab load lands) before B's trumpet answers. Returns (B's
        trumpet request, the status and request of A's last gate)."""
        req_b = self.request_of(self.show(model, BH, logger=other), BH)
        self.assertEqual(self.trumpet_revisit(BH, req_b), ("wait", None))
        self.load(req_b, BH)
        status, go_b = self.trumpet_gate(BH)
        self.assertEqual(status, "load")
        self.assertEqual(self.trumpet_keys[BH]["key"], [BH, ALL_M9])        # B's answer not here yet
        req_a = self.request_of(self.show(model, BH), BH)
        self.assertEqual(self.trumpet_revisit(BH, req_a), ("wait", None))
        self.load(req_a, BH)
        self.assertEqual(self.stores[BH]["key"], req_a["key"])
        return (go_b,) + self.trumpet_gate(BH)

    def test_back_during_other_load(self):
        """logger A loaded, B's trumpet load in flight, back to A (its tab load lands): the gate passes A again, not "kept" (B's answer would overwrite A's key and data); the new loader call replaces B's (Dash drops B's answer); A is fetched again, the card ends with A's data; also when B's answer has landed first"""
        model = self.model()
        self.open_trumpet(model, BH)
        n = len(self.trumpet_made)
        rev = self.trumpet_stores[BH]["rev"]
        for b_lands_first in (False, True):
            with self.subTest(b_lands_first=b_lands_first):
                go_b, status, go_a = self.back_during_other_load(model)
                self.assertEqual(status, "load")
                self.assertEqual(go_a["key"], [BH, ALL_M9])
                self.assertEqual(self.trumpet_keys[BH]["pending"]["key"], data.key_text([BH, ALL_M9]))
                self.assertEqual(self.trumpet_gate(BH)[0], "pending")       # A in flight now
                if b_lands_first:           # not dropped: it landed before the new call
                    self.run_trumpet(go_b, BH)
                    self.assertEqual(self.trumpet_stores[BH]["key"], [BH, TEKBOX_M9])
                self.run_trumpet(go_a, BH)  # else Dash has dropped B's answer
                self.assertEqual(self.trumpet_stores[BH]["key"], [BH, ALL_M9])
                self.assertNotEqual(self.trumpet_stores[BH]["rev"], rev)
                rev = self.trumpet_stores[BH]["rev"]
                self.assertEqual(self.trumpet_keys[BH], {"key": [BH, ALL_M9], "pending": None})
                self.assertEqual(self.trumpet_gate(BH)[0], "kept")
                self.assertEqual(self.trumpet_part(BH)["years"], [2024])
        self.assertEqual(len(self.trumpet_made), 4 * n)         # A; A again; B, then A again

    def test_kept_with_expired_mark(self):
        """back to the loaded logger while another's mark has expired (that load never answered): "kept", no request"""
        model = self.model()
        self.open_trumpet(model, BH)
        self.trumpet_keys[BH]["pending"] = {"key": data.key_text([BH, TEKBOX_M9]), "t": 1_000_000.0}
        self.assertEqual(self.trumpet_gate(BH, now_ms=1_000_000.0 + data.PENDING_SECONDS * 1000 + 1)[0], "kept")
        self.assertEqual(self.trumpet_gate(BH, now_ms=1_000_000.0 + 1000)[0], "load")

    def test_key_text(self):
        """the pending mark's key as the browser's JSON.stringify writes it (no spaces): both gates' Python references (trumpet.gate, data.gate) write it so and recognise a mark the browser wrote"""
        key = [BH, ALL_M9]
        self.assertEqual(data.key_text(key), '["SIS2024-03","all:NUKI-SIS-M9"]')
        self.assertEqual(data.key_text(["Ø", None]), '["Ø",null]')
        tab_key = [BH, ALL_M9, "2024-10-14", "2024-10-18", "daily"]
        _, _, ks = trumpet.gate({"key": tab_key}, None, None, 1000.0)
        self.assertEqual(ks["pending"]["key"], '["SIS2024-03","all:NUKI-SIS-M9"]')
        browser = {"key": None, "pending": {"key": '["SIS2024-03","all:NUKI-SIS-M9"]', "t": 1000.0}}
        self.assertEqual(trumpet.gate({"key": tab_key}, None, browser, 2000.0)[0], "pending")
        _, ks = data.gate({"key": tab_key}, None, 1000.0)
        self.assertEqual(ks["pending"]["key"], '["SIS2024-03","all:NUKI-SIS-M9","2024-10-14","2024-10-18","daily"]')
        go, ks = data.gate({"key": tab_key}, {"key": None, "pending": ks["pending"]}, 2000.0)
        self.assertIs(go, no_update)
        self.assertIs(ks, no_update)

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

    def test_tab_error(self):
        """a failed tab load (the tab store holds its error): no trumpet request (both gates: "error"); the next successful tab load triggers it"""
        model = self.model()
        with mock.patch.object(self.client, "installation_daily",
                               side_effect=api_client.ApiError(v2_texts.API_INVALID, "test")):
            req, _ = self.open(model, BH)
        self.assertTrue(self.stores[BH]["error"])
        self.assertEqual(self.trumpet_gate(BH), ("error", None))
        self.assertEqual(self.trumpet_revisit(BH, req), ("error", None))
        self.assertEqual(self.trumpet_made, [])
        self.assertIsNone(self.trumpet_keys.get(BH))
        self.assertEqual(self.open_trumpet(model, BH)[1], "load")       # the tab loads, then the trumpet
        self.assertEqual(self.trumpet_part(BH)["years"], [2024])
        self.assertIn("store.error", trumpet.GATE_JS)
        self.assertIn("store.error", trumpet.REVISIT_JS)

    def test_unexpected_error(self):
        """any other exception: logged once (ERROR), the card's error note without a traceback, the next trigger retries"""
        model = self.model()
        self.open(model, BH)
        _, go = self.trumpet_gate(BH)
        with mock.patch.object(trumpet.tr, "daily_data", side_effect=RuntimeError("boom")), \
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
        """the info line under the plot (T6): the data used, then "hydrological year 2024–2025 (1 August to 31 July), daily means" (or "daily extremes"), then "incomplete: N % of the days" (one value, or the range over the depths) for an incomplete year, joined by " · " as the profile's; capitalised without a prefix"""
        prefix = "Borehole B · CR300 (1) · daily data 2024-08-01 to 2025-05-10"
        self.assertEqual(trumpet.year_label(trumpet_dict(), "means", prefix),
                         prefix + " · hydrological year 2024–2025 (1 August to 31 July), daily means")
        self.assertEqual(trumpet.year_label(trumpet_dict(mode="extremes"), "extremes", prefix),
                         prefix + " · hydrological year 2024–2025 (1 August to 31 July), daily extremes")
        self.assertEqual(trumpet.year_label(trumpet_dict(complete=False, valid_days=(314, 314)), "means", prefix),
                         prefix + " · hydrological year 2024–2025 (1 August to 31 July), daily means"
                         " · incomplete: 86 % of the days")
        self.assertTrue(trumpet.year_label(trumpet_dict(complete=False, valid_days=(18, 135)), "means")
                        .endswith(" · incomplete: 5–37 % of the days"))
        self.assertEqual(trumpet.year_label(trumpet_dict(), "means"),
                         "Hydrological year 2024–2025 (1 August to 31 July), daily means")
        self.assertEqual(texts.TRUMPET_INCOMPLETE.format(coverage="86"), "incomplete: 86 % of the days")
        self.assertEqual(v2_texts.HEADING_SEP, " · ")

    def test_source_text(self):
        """the info line's source (T6), as the profile's: the installation's label, then the single logger's short label, or "All loggers: a; b" of the loggers in the joined record, "(joined by depth)" for more than one; then the record: daily data <first> to <last>"""
        devices = [{"value": "deveui:1", "label": "Tekbox (1), 2024-01-01 to 2024-06-01"},
                   {"value": "serial:S:2", "label": "CR300 (2), 2024-06-01 to 2025-01-01"}]
        req = {"scope": "B", "label": "Borehole B", "logger": "deveui:1", "devices": devices}
        self.assertEqual(trumpet.source_text(req, devices[:1]), "Borehole B · Tekbox (1)")
        req_all = dict(req, logger=ALL_M9)
        self.assertEqual(trumpet.source_text(req_all, devices),
                         "Borehole B · All loggers: Tekbox (1); CR300 (2) (joined by depth)")
        self.assertEqual(trumpet.source_text(req_all, devices[1:]), "Borehole B · All loggers: CR300 (2)")
        self.assertEqual(trumpet.source_text(dict(req_all, label=None), []),
                         "B · All loggers: " + v2_texts.INFO_NO_LOGGER)
        self.assertEqual(trumpet.record_text("S", "2024-01-02", "2024-03-04"), "S · daily data 2024-01-02 to 2024-03-04")
        # the same parts as the profile's source (gt_profile.store_part: req.label · data.who)
        self.assertEqual(v2_texts.HEADING_ALL.format(loggers="Tekbox (1); CR300 (2)"), "All loggers: Tekbox (1); CR300 (2)")

    def test_single_logger_source(self):
        """with a single logger, the trumpet's info line names that logger (its short label), as the profile's source does"""
        model = self.model()
        self.open_trumpet(model, BH, logger=TEKBOX_M9, period=TEKBOX_DAYS)
        label = self.trumpet_stores[BH]["part"]["labels"]["means"]["2024"]
        name = join.short_label(next(d for d in model["devices"] if d["value"] == TEKBOX_M9))
        self.assertTrue(label.startswith(f"Borehole SIS2024-03 · {name} · daily data 2024-10-14 to 2024-10-18 · "), label)
        profile_source = self.part(BH, gt_profile.NAME)["store"]["source"]
        self.assertEqual(profile_source, f"Borehole SIS2024-03 · {name}")      # the same wording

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
        self.assertNotIn("incomplete", part["labels"]["means"]["2023"])             # 336/366 >= 90 %
        self.assertTrue(part["labels"]["means"]["2025"].endswith(" · incomplete: 17 % of the days"))
        self.assertTrue(part["labels"]["extremes"]["2025"].endswith(" · incomplete: 17 % of the days"))
        self.assertEqual(part["labels"]["means"]["2023"],          # no source: the record's days first
                         "daily data 2023-08-01 to 2025-09-30 · hydrological year 2023–2024 (1 August to 31 July), "
                         "daily means")
        self.assertNotEqual(part["figures"]["means"]["2024"], part["figures"]["extremes"]["2024"])
        self.assertLess(len(json.dumps(part)), 40_000)

    def test_layout(self):
        """the card: TSP's slider (step None: only the years; no track; mouseup), the label under it, the Means / Daily extremes switch (means), the plot TRUMPET_STYLE's size (T8: 450 px tall and at most 562 px wide, height/width 0.8), the "Show values" fold (closed) under it"""
        from v3.plots.style import TRUMPET_STYLE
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
        self.assertEqual(part("graph")["props"]["style"], {"height": "450px", "maxWidth": "562px"})
        self.assertEqual(part("graph")["props"]["style"], TRUMPET_STYLE.graph_style())
        self.assertEqual(part("graph")["props"]["figure"]["layout"]["height"], TRUMPET_STYLE.height)
        self.assertEqual((TRUMPET_STYLE.height, TRUMPET_STYLE.max_width), (450, 562))
        self.assertLessEqual(TRUMPET_STYLE.height / TRUMPET_STYLE.max_width, 1.2)
        self.assertGreaterEqual(TRUMPET_STYLE.height / TRUMPET_STYLE.max_width, 0.8)
        self.assertIn(json.dumps({"card": "trumpet", "part": "label", "scope": BH}, sort_keys=True), by_id)
        folds = [c for c in components(json.loads(json.dumps(card, default=lambda o: o.to_plotly_json())))
                 if c["type"] == "Details"]
        self.assertEqual(len(folds), 1)
        self.assertNotIn("open", folds[0]["props"])                 # closed: the browser's own toggle
        self.assertEqual(folds[0]["props"]["children"][0]["props"]["children"], texts.VALUES_SHOW)
        self.assertEqual(folds[0]["props"]["children"][1]["props"]["id"], {"card": "trumpet", "scope": BH, "part": "table"})
        # T6: title, slider row (on top), plot, info line, button row (the mode switch), the fold
        body = json.loads(json.dumps(card, default=lambda o: o.to_plotly_json()))["props"]["children"]["props"]["children"][-1]
        kids = body["props"]["children"]
        self.assertEqual(kids[0]["props"]["className"], "nuki-v3-slider-row")
        self.assertEqual(kids[0]["props"]["children"][0]["props"]["children"], texts.TRUMPET_YEAR)
        self.assertEqual(kids[0]["props"]["children"][1]["props"]["children"]["props"]["id"]["part"], "year")
        self.assertEqual(kids[1]["props"]["id"]["part"], "graph")
        self.assertEqual((kids[2]["props"]["id"]["part"], kids[2]["props"]["className"]),
                         ("label", "nuki-info nuki-v3-plot-info"))
        self.assertEqual(kids[3]["props"]["className"], "nuki-v3-button-row")
        self.assertEqual(kids[3]["props"]["children"][1]["props"]["children"]["props"]["id"]["part"], "mode")
        self.assertEqual(kids[4]["type"], "Details")

    def test_aligned_with_profile(self):
        """T6: the trumpet figure has the profile's height and margins (T8: TRUMPET_STYLE's, = PROFILE_STYLE's) and its depth axis reaches the deeper of the record's depths and the load request's depth_max (the installation's, from the station model), padded by DEPTH_PAD; the gate puts the installation's label and depth into the load request"""
        from v3.plots import DEPTH_PAD
        from v3.plots.style import PROFILE_STYLE, TRUMPET_STYLE
        days = np.arange(np.datetime64("2023-08-01"), np.datetime64("2024-10-01"))
        sel = synthetic(days)
        own = trumpet.trumpet_part(sel, "B1")["figures"]["means"]["2023"]["layout"]
        self.assertEqual(list(own["yaxis"]["range"]), [2.0 * DEPTH_PAD, 0])
        self.assertEqual(dict(own["margin"]), TRUMPET_STYLE.margin.as_dict())
        self.assertEqual(dict(own["margin"]), PROFILE_STYLE.margin.as_dict())
        self.assertEqual(own["height"], TRUMPET_STYLE.height)
        self.assertEqual(own["height"], PROFILE_STYLE.height)
        deep = trumpet.trumpet_part(sel, "B1", depth_max=10.0)["figures"]["extremes"]["2023"]["layout"]
        self.assertEqual(list(deep["yaxis"]["range"]), [10.0 * DEPTH_PAD, 0])
        shallow = trumpet.trumpet_part(sel, "B1", depth_max=1.0)["figures"]["means"]["2024"]["layout"]
        self.assertEqual(list(shallow["yaxis"]["range"]), [2.0 * DEPTH_PAD, 0])
        model = self.model()
        go = trumpet.load_request([BH, ALL_M9], model)
        self.assertEqual(go["label"], "Borehole SIS2024-03")
        self.assertEqual(go["depth_max"], data.installation_depth(model, BH))
        self.assertEqual(go["depth_max"], 0.5)          # the stub's deepest sensor there: -0.50 m
        for fn in (trumpet.DEPTH_FN, trumpet.LABEL_FN):
            self.assertIn(fn, trumpet.GATE_JS)
            self.assertIn(fn, trumpet.REVISIT_JS)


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
        self.assertIn("var label = (part.labels[mode] || {})[y] || '';", trumpet.DRAW_JS)   # a text (T6)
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



def ts_patch(out: dict) -> dict:
    """``gt_timeseries.marks``' result as the Dash Patch that ``MARKS_JS`` builds."""
    return {"__dash_patch_update": "__dash_patch_update",
            "operations": [{"operation": "Assign", "location": ["layout", k], "params": {"value": out[k]}}
                           for k in ("shapes", "annotations") if k in out]}


def with_marks(fig, view, day, store, year):
    """The figure after ``MARKS_JS`` (unchanged when it returns no_update)."""
    out = gt_timeseries.marks(fig, view, day, store, year)
    return fig if out is None else apply_patch(fig, ts_patch(out))


class BandTest(TrumpetCase):
    """The year band in the borehole time series (PLAN_v3-trumpet.md T3)."""

    CHANGE = {"type": "line", "xref": "x", "yref": "paper", "x0": "2024-03-01 00:00:00", "x1": "2024-03-01 00:00:00",
              "y0": 0, "y1": 1, "name": "logger-change"}
    TITLE = {"text": "Ground temperature", "name": "row:ground", "x": 0, "y": 1}
    CHANGE_LABEL = {"text": "Tekbox →", "name": "logger-change", "x": "2024-03-01 00:00:00", "y": 1}

    def figure(self):
        return {"data": [{"x": ["2023-01-01", "2023-06-01", "2025-06-30"]},
                         {"x": [None, "2023-02-01T06:00:00", None, "2024-01-01T12:00:00", None]}, {"y": [1]}],
                "layout": {"shapes": [dict(self.CHANGE)], "annotations": [dict(self.CHANGE_LABEL), dict(self.TITLE)],
                           "yaxis": {"domain": [0.0, 1.0]}}}

    def test_time_band(self):
        """time_band: TSP's year_band (colour, label "2023–2024" over 1 February) named, from y0 to the top; None without a year or outside the data; clipped to the data's x extent, the label then at the clipped right end; time_text"""
        self.assertIsNone(tr.time_band(None, "2020-01-01 00:00:00", "2030-01-01 00:00:00"))
        self.assertIsNone(tr.time_band(2023, None, None))
        shape, label = tr.time_band(2023, "2020-01-01 00:00:00", "2030-01-01 00:00:00", 0.25)
        tsp_shape, tsp_label = tr.year_band(2023)
        self.assertEqual(shape, dict(tsp_shape, x0="2023-08-01 00:00:00", x1="2024-08-01 00:00:00", y0=0.25,
                                     name=tr.BAND_NAME))
        self.assertEqual(label, dict(tsp_label, name=tr.BAND_LABEL_NAME, **tr.BAND_LABEL_INSIDE))
        self.assertEqual((shape["fillcolor"], shape["y1"], shape["yref"], shape["layer"]),
                         (tr.ACCENT_BAND, 1, "paper", "below"))
        # inside the band, below the top edge (not above it, where the logger-change labels are)
        self.assertEqual((label["text"], label["x"], label["y"], label["yanchor"], label["yshift"]),
                         ("2023–2024", "2024-02-01", 1, "top", -2))
        shape, label = tr.time_band(2023, "2023-10-14 00:00:00", "2024-03-10 12:00:00")
        self.assertEqual((shape["x0"], shape["x1"], shape["y0"]), ("2023-10-14 00:00:00", "2024-03-10 12:00:00", 0.0))
        self.assertEqual((label["x"], label["xanchor"]), ("2024-03-10 12:00:00", "right"))
        # data to the year's last day (a daily value sits at 00:00): a whole year, labelled as such
        shape, label = tr.time_band(2023, "2023-08-01 00:00:00", "2024-07-31 00:00:00")
        self.assertEqual((shape["x0"], shape["x1"]), ("2023-08-01 00:00:00", "2024-08-01 00:00:00"))
        self.assertEqual(label, dict(tsp_label, name=tr.BAND_LABEL_NAME, **tr.BAND_LABEL_INSIDE))
        shape, label = tr.time_band(2023, "2023-10-14 00:00:00", "2024-07-31 18:00:00")
        self.assertEqual((shape["x0"], shape["x1"], label["x"]), ("2023-10-14 00:00:00", "2024-08-01 00:00:00",
                                                                 "2024-08-01 00:00:00"))
        shape, label = tr.time_band(2023, "2023-08-01 00:00:00", "2024-07-30 23:59:59")     # a day short: cut
        self.assertEqual((shape["x1"], label["x"], label["xanchor"]), ("2024-07-30 23:59:59",) * 2 + ("right",))
        self.assertEqual(tr.time_band(2023, "2024-07-31 00:00:00", "2024-07-31 00:00:00")[0]["x1"],
                         "2024-08-01 00:00:00")
        self.assertIsNone(tr.time_band(2022, "2023-10-14 00:00:00", "2024-03-10 00:00:00"))
        self.assertIsNone(tr.time_band(2024, "2023-10-14 00:00:00", "2024-08-01 00:00:00"))
        self.assertEqual([tr.time_text(v) for v in ("2024-08-01", "2024-08-01T06:00:00", "2024-08-01 06:00:00.500")],
                         ["2024-08-01 00:00:00", "2024-08-01 06:00:00", "2024-08-01 06:00:00"])

    def test_merge(self):
        """marks: the band replaces only the band (found by name, not index): the figure's other shapes and annotations stay as they are, the band first among the shapes, its label last among the annotations (the zoom's annotation indices do not move); the same year again: no change (no_update); no year: the band and its label go"""
        fig, view = self.figure(), {"base": {"px": [300]}}
        self.assertEqual(gt_timeseries.x_extent(fig), ("2023-01-01 00:00:00", "2025-06-30 00:00:00"))
        out = gt_timeseries.marks(fig, view, None, None, 2023)
        self.assertEqual([s["name"] for s in out["shapes"]], [tr.BAND_NAME, "logger-change"])
        self.assertEqual(out["shapes"][1:], [self.CHANGE])
        self.assertEqual(out["annotations"][:2], [self.CHANGE_LABEL, self.TITLE])
        self.assertEqual(out["annotations"][2]["name"], tr.BAND_LABEL_NAME)
        fig = apply_patch(fig, ts_patch(out))
        self.assertIsNone(gt_timeseries.marks(fig, view, None, None, 2023))
        out = gt_timeseries.marks(fig, view, None, None, 2024)
        self.assertEqual(out["shapes"], [tr.time_band(2024, "2023-01-01 00:00:00", "2025-06-30 00:00:00")[0],
                                         self.CHANGE])
        self.assertEqual(out["annotations"][:2], [self.CHANGE_LABEL, self.TITLE])
        self.assertEqual(out["annotations"][2]["text"], "2024–2025")
        self.assertEqual(out["annotations"][2]["xanchor"], "right")         # clipped at 2025-06-30
        fig = apply_patch(fig, ts_patch(out))
        self.assertEqual(len(fig["layout"]["shapes"]), 2)
        self.assertEqual(len(fig["layout"]["annotations"]), 3)
        out = gt_timeseries.marks(fig, view, None, None, None)
        self.assertEqual(out, {"shapes": [self.CHANGE], "annotations": [self.CHANGE_LABEL, self.TITLE]})
        self.assertIsNone(gt_timeseries.marks(fig, None, None, None, 2023))        # no data drawn
        self.assertIsNone(gt_timeseries.marks(fig, {"base": None}, None, None, 2023))
        self.assertIsNone(gt_timeseries.marks(self.figure(), view, None, None, 2019))   # outside the data

    def test_day_marker_keeps_band(self):
        """the profile's day marker (now drawn by the same callback, gt_timeseries.MARKS_JS): v2's day marker of the day (clamped as profile.js), named; moving the day moves only the marker, the band stays; the profile's drawing no longer writes the time series' shapes"""
        model = self.model()
        self.open_trumpet(model, BH)
        store = self.part(BH, gt_profile.NAME)["store"]
        part = self.part(BH, gt_timeseries.NAME)
        fig, view = part["figure"], part["view"]
        year = self.trumpet_part(BH)["default"]
        first, last = store["first"], store["first"] + store["n"] - 1
        self.assertEqual(gt_profile.day_marker(None, store),
                         dict(figures.day_marker(v2_profile.day_text(last)), name=gt_profile.MARKER_NAME))
        self.assertEqual(gt_profile.day_marker(first - 10, store)["x0"], f"{v2_profile.day_text(first)} 00:00:00")
        self.assertIsNone(gt_profile.day_marker(None, None))
        drawn = with_marks(fig, view, None, store, year)
        shapes = drawn["layout"]["shapes"]
        self.assertEqual([s.get("name") for s in shapes[:2]], [tr.BAND_NAME, gt_profile.MARKER_NAME])
        self.assertEqual(shapes[2:], fig["layout"].get("shapes") or [])       # the logger change lines
        out = gt_timeseries.marks(drawn, view, first, store, year)
        self.assertEqual(set(out), {"shapes"})                                  # the label is untouched
        self.assertEqual(out["shapes"][0], shapes[0])                           # the band stays
        self.assertEqual(out["shapes"][1], gt_profile.day_marker(first, store))
        self.assertEqual(out["shapes"][2:], shapes[2:])
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        profile_draw = [d for d in deps if '"card":"gt_profile","part":"graph"' in d["output"]]
        self.assertEqual(len(profile_draw), 1)
        self.assertNotIn('"card":"gt_timeseries"', profile_draw[0]["output"])
        self.assertNotIn("out.concat", gt_profile.DRAW_JS)

    def test_after_redraw(self):
        """the band comes back after every redraw of the time series (the copy's figure has none): a load, a comparison pick (re-composition: the band then spans the ground row only, not the comparison row, and its label comes after the comparison row's title), Full mode (raw x), a Full zoom (which patches traces and row titles by index: still the row titles)"""
        model = self.model()
        self.open_trumpet(model, BH)
        store = self.part(BH, gt_profile.NAME)["store"]
        year = self.trumpet_part(BH)["default"]
        fig, view, _ = self.drawn(BH, gt_timeseries.NAME)
        self.assertFalse(any(s.get("name") == tr.BAND_NAME for s in fig["layout"].get("shapes") or []))
        drawn = with_marks(fig, view, None, store, year)
        band = drawn["layout"]["shapes"][0]
        self.assertEqual(band["name"], tr.BAND_NAME)
        self.assertEqual(band["y0"], 0.0)
        lo, hi = gt_timeseries.x_extent(fig)
        self.assertTrue(lo <= band["x0"] < band["x1"] <= hi)
        self.pick(BH, gt_timeseries.NAME, [AIR], req=self.tab_requests[BH])
        fig, view, picks = self.drawn(BH, gt_timeseries.NAME)
        self.assertEqual(picks, [AIR])
        self.assertFalse(any(s.get("name") == tr.BAND_NAME for s in fig["layout"].get("shapes") or []))
        drawn = with_marks(fig, view, None, store, year)
        band = drawn["layout"]["shapes"][0]
        ground = fig["layout"]["yaxis"]["domain"]
        self.assertGreater(ground[0], 0.1)
        self.assertEqual((band["name"], band["y0"], band["y1"]), (tr.BAND_NAME, ground[0], 1))
        names = [a.get("name") for a in drawn["layout"]["annotations"]]
        self.assertEqual(names[-1], tr.BAND_LABEL_NAME)
        self.assertLess(names.index("row:compare"), len(names) - 1)
        for _title, _keys, i in view["rows"]:
            self.assertTrue(names[i].startswith("row:"), names)
        self.assertEqual(sum(s.get("name") == gt_profile.MARKER_NAME for s in drawn["layout"]["shapes"]), 1)
        # Full: raw x; the zoom patch leaves the shapes and the label alone
        self.open_trumpet(model, BH, period=TEKBOX_DAYS, mode="full")
        store = self.part(BH, gt_profile.NAME)["store"]
        part = self.part(BH, gt_timeseries.NAME)
        fig, view = part["figure"], part["view"]
        self.assertIn("T", fig["data"][0]["x"][0])
        drawn = with_marks(fig, view, None, store, year)
        lo, hi = gt_timeseries.x_extent(fig)
        self.assertTrue(lo.startswith("2024-10-14"))
        self.assertEqual((drawn["layout"]["shapes"][0]["x0"], drawn["layout"]["shapes"][0]["x1"]), (lo, hi))
        r = self.zoom(BH, {"xaxis.range[0]": "2024-10-15 00:00:00", "xaxis.range[1]": "2024-10-16 00:00:00"}, view)
        patch = r[sid({"card": gt_timeseries.NAME, "scope": BH, "part": "graph"})]["figure"]
        self.assertFalse([op for op in patch["operations"] if op["location"][:2] == ["layout", "shapes"]])
        zoomed = apply_patch(drawn, patch)
        self.assertEqual(zoomed["layout"]["annotations"][-1], drawn["layout"]["annotations"][-1])
        self.assertEqual(zoomed["layout"]["shapes"], drawn["layout"]["shapes"])
        out = gt_timeseries.marks(zoomed, view, None, store, year)     # re-applied after the view patch
        lo, hi = gt_timeseries.x_extent(zoomed)
        self.assertTrue(lo >= "2024-10-15 00:00:00" and hi <= "2024-10-16 00:00:00", (lo, hi))
        self.assertEqual((out["shapes"][0]["x0"], out["shapes"][0]["x1"]), (lo, hi))
        self.assertEqual(out["shapes"][1:], zoomed["layout"]["shapes"][1:])

    def test_clientside(self):
        """the browser's twins: MARKS_JS (one writer of the marker and the band, names not indices, the Patch of the changed lists, no_update else), BAND_FN with year_band's style and the names, MARKER_FN with the marker's name"""
        js = gt_timeseries.MARKS_JS
        self.assertIn(trumpet.BAND_FN, js)
        self.assertIn(gt_profile.MARKER_FN, js)
        for name in (tr.BAND_NAME, tr.BAND_LABEL_NAME, gt_profile.MARKER_NAME):
            self.assertIn(json.dumps(name), js)
        self.assertIn('patch.assign(["layout", "shapes"], out.shapes)', js)
        self.assertIn('patch.assign(["layout", "annotations"], out.annotations)', js)
        self.assertIn("if (!out) { return dc.no_update; }", js)
        self.assertNotRegex(js, r"shapes\[\d")                     # never by index
        shape, label = tr.year_band(2000)
        self.assertIn(json.dumps(shape), trumpet.BAND_FN)
        self.assertIn(json.dumps(label), trumpet.BAND_FN)
        self.assertIn('y + "\\u2013" + (y + 1)', trumpet.BAND_FN)
        self.assertIn('label.xanchor = "right"', trumpet.BAND_FN)
        self.assertIn('"-08-01 00:00:00"', trumpet.BAND_FN)
        self.assertIn('"-07-31 00:00:00"', trumpet.BAND_FN)

    def test_registered(self):
        """the marks callback: first Output the time series graph's figure (allow_duplicate, inside the tab content), Inputs its view store (every redraw sets it), the trumpet's year slider, the profile's day slider and store, State the graph's figure; prevent_initial_call"""
        deps = self.http.get("/app/nuki/v3/_dash-dependencies").get_json()
        cid = lambda card, part: json.dumps({"card": card, "part": part, "scope": ["MATCH"]}, separators=(",", ":"))  # noqa: E731
        marks = [d for d in deps if d.get("clientside_function")
                 and d["output"].startswith(cid("gt_timeseries", "graph") + ".figure@")
                 and any(i["id"] == cid("trumpet", "year") for i in d["inputs"])]
        self.assertEqual(len(marks), 1)
        d = marks[0]
        self.assertEqual([(i["id"], i["property"]) for i in d["inputs"]],
                         [(cid("gt_timeseries", "view"), "data"), (cid("trumpet", "year"), "value"),
                          (cid("gt_profile", "day"), "value"), (cid("gt_profile", "store"), "data")])
        self.assertEqual([(s["id"], s["property"]) for s in d["state"]], [(cid("gt_timeseries", "graph"), "figure")])
        self.assertTrue(d["prevent_initial_call"])


if __name__ == "__main__":
    unittest.main()
