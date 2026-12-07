"""Unit tests of the Full window per tab of the v3 page (PLAN_v3-trumpet.md T9;
app/v3/cards/data.py: ``installation_range``, ``device_range``, ``full_window``, the Full load,
the Full zoom): Full mode loads the last year of the tab's own data in the chosen period, not
of the period; less than a year of data is drawn on a one-year axis from its first day; no
data in the period: no request. Driven over HTTP as test_v3_borehole.py does (its helpers are
reused). Fixture (tests/fixtures/make_fixtures.py), modelled on NUKI-SIS-M9 on dev: All
loggers of Mast 9 span 2024-10-14..2026-09-23, but borehole SIS2024-03 has data only
2024-10-14..18 (its Tekbox stopped), SIS2026-02 only 2026-09-19..23 (the Campbell), the mast
both. Each test's docstring is its name in the test output ("unit: v3_full_window:
<docstring>")."""
import datetime as dt
import unittest

from support import config  # noqa: F401  (sets up sys.path and the settings)

from v2 import texts as v2_texts  # noqa: E402
from v3 import tabs, texts  # noqa: E402
from v3.cards import card_id, data, devices, gt_profile, gt_timeseries  # noqa: E402
from v3.plots import timeseries  # noqa: E402

from test_v3_borehole import PERIOD, TEKBOX_DAYS, BoreholeCase, sid  # noqa: E402
from test_v3_compare import AIR, CompareCase  # noqa: E402
from test_v3_page import ALL_M9, MAST_M9, TEKBOX_M9, text_of  # noqa: E402

D = dt.date
BH = "SIS2024-03"           # data 2024-10-14..18 only
BH2 = "SIS2026-02"          # data 2026-09-19..23 only
TEKBOX_AXIS = ["2024-10-14 00:00:00", "2025-10-13 23:59:59"]    # a year from the first day


def raw_window(p) -> tuple:
    return p["start"], p["end"]


def x_range(fig, axis="xaxis"):
    return list(fig["layout"][axis]["range"])


class FullWindowRulesTest(unittest.TestCase):
    def test_short_overlap_left_justified(self):
        """less than a year of data in the period: only that is loaded, on a one-year axis from its first day (M9: SIS2024-03 2024-09-16..2025-02-11)"""
        w = data.full_window(D(2024, 9, 16), D(2026, 11, 18), (D(2024, 9, 16), D(2025, 2, 11)))
        self.assertEqual((w.first, w.last), (D(2024, 9, 16), D(2025, 2, 11)))
        self.assertEqual(w.axis, (D(2024, 9, 16), D(2025, 9, 15)))
        self.assertEqual(w.adjusted, "short")
        self.assertFalse(w.limited)

    def test_short_overlap_up_to_date(self):
        """less than a year of data that runs to the period's end: only that is loaded, the axis is v2's (the last year of the period)"""
        w = data.full_window(D(2024, 9, 16), D(2026, 11, 18), (D(2026, 9, 19), D(2026, 11, 18)))
        self.assertEqual((w.first, w.last), (D(2026, 9, 19), D(2026, 11, 18)))
        self.assertEqual(w.axis, (D(2025, 11, 19), D(2026, 11, 18)))
        self.assertEqual(w.adjusted, "short")

    def test_short_axis_stops_at_period_end(self):
        """the one-year axis does not run past the chosen period's end"""
        w = data.full_window(D(2025, 1, 1), D(2025, 6, 30), (D(2024, 1, 1), D(2025, 3, 31)))
        self.assertEqual((w.first, w.last), (D(2025, 1, 1), D(2025, 3, 31)))
        self.assertEqual(w.axis, (D(2025, 1, 1), D(2025, 6, 30)))
        self.assertEqual(w.adjusted, "short")

    def test_year_or_more(self):
        """a year or more of data in the period: its last year, ending on its last day"""
        w = data.full_window(D(2023, 1, 1), D(2026, 11, 18), (D(2024, 9, 16), D(2025, 11, 30)))
        self.assertEqual((w.first, w.last), (D(2024, 12, 1), D(2025, 11, 30)))
        self.assertEqual(w.axis, (w.first, w.last))
        self.assertEqual(w.adjusted, "last_year")
        self.assertTrue(w.limited)
        exactly = data.full_window(D(2023, 1, 1), D(2026, 11, 18), (D(2024, 3, 1), D(2025, 2, 28)))
        self.assertEqual((exactly.first, exactly.last, exactly.axis), (D(2024, 3, 1), D(2025, 2, 28),
                                                                       (D(2024, 3, 1), D(2025, 2, 28))))

    def test_unchanged_when_data_covers_the_period(self):
        """data over the whole period, or nothing known: v2's window (the period's last year), not adjusted"""
        for rng in ((None, None), (D(2020, 1, 1), D(2027, 1, 1)), (D(2025, 1, 1), None)):
            w = data.full_window(D(2025, 1, 1), D(2026, 11, 18), rng)
            self.assertEqual((w.first, w.last, w.axis), (D(2025, 11, 19), D(2026, 11, 18),
                                                         (D(2025, 11, 19), D(2026, 11, 18))), rng)
            self.assertIsNone(w.adjusted)
            self.assertTrue(w.limited)
        short = data.full_window(D(2025, 1, 1), D(2025, 3, 1), (D(2024, 1, 1), D(2025, 6, 1)))
        self.assertEqual((short.first, short.last, short.axis, short.adjusted),
                         (D(2025, 1, 1), D(2025, 3, 1), (D(2025, 1, 1), D(2025, 3, 1)), None))

    def test_no_overlap(self):
        """no data in the period (or no logger recorded it): no window"""
        self.assertIsNone(data.full_window(D(2025, 3, 1), D(2026, 11, 18), (D(2024, 9, 16), D(2025, 2, 11))))
        self.assertIsNone(data.full_window(D(2025, 3, 1), D(2026, 11, 18), None))

    def test_leap_day(self):
        """a short overlap starting on 29 February: the axis ends on 28 February a year later"""
        w = data.full_window(D(2024, 1, 1), D(2026, 1, 1), (D(2024, 2, 29), D(2024, 5, 1)))
        self.assertEqual(w.axis, (D(2024, 2, 29), D(2025, 2, 28)))

    def test_note(self):
        """the info line's note says when the window follows the tab's data (borehole, mast, device)"""
        req = data.Request(data={"kind": "borehole", "fetch": "installation"}, scope=BH, station=None, label=BH,
                           logger_value=ALL_M9, logger=None, start=D(2024, 9, 16), end=D(2026, 11, 18),
                           mode="full", cards=[], devices=[])
        short = data.full_window(req.start, req.end, (D(2024, 9, 16), D(2025, 2, 11)))
        self.assertEqual(data.full_note(req, short),
                         texts.FULL_SHORT.format(place="at this borehole", start="2024-09-16", end="2025-02-11"))
        year = data.full_window(D(2023, 1, 1), D(2026, 11, 18), (D(2024, 2, 12), D(2025, 2, 11)))
        self.assertEqual(data.full_note(req, year),
                         "Full: the last year with data at this borehole (2024-02-12 to 2025-02-11).")
        dev = data.Request(**dict(vars(req), data={"fetch": "devices"}))
        self.assertIn("from this device", data.full_note(dev, short))
        plain = data.full_window(D(2025, 1, 1), D(2026, 11, 18), (None, None))
        self.assertEqual(data.full_note(req, plain), v2_texts.INFO_FULL_LIMIT)


class RangeTest(BoreholeCase):
    def req(self, model, scope, logger=ALL_M9, mode="full"):
        r = data.request(model, scope, logger, PERIOD[0], PERIOD[1], mode, [], "installation")
        return data.parse_request(r, None)

    def test_station_model_lasts(self):
        """the station model gives each device's first and last measurement per installation"""
        model = self.model()
        tekbox = next(d for d in model["devices"] if d["value"] == TEKBOX_M9)
        self.assertEqual(tekbox["firsts"][BH][:10], "2024-10-14")
        self.assertEqual(tekbox["lasts"][BH][:10], "2024-10-18")
        self.assertEqual(set(tekbox["lasts"]), set(tekbox["firsts"]))

    def test_installation_range(self):
        """the installation's data range: over the loggers that recorded it, or the selected one only"""
        model = self.model()
        self.assertEqual(data.installation_range(self.req(model, BH)), (D(2024, 10, 14), D(2024, 10, 18)))
        self.assertEqual(data.installation_range(self.req(model, BH2)), (D(2026, 9, 19), D(2026, 9, 23)))
        self.assertEqual(data.installation_range(self.req(model, MAST_M9)), (D(2024, 10, 14), D(2026, 9, 23)))
        self.assertEqual(data.installation_range(self.req(model, MAST_M9, logger=TEKBOX_M9)),
                         (D(2024, 10, 14), D(2024, 10, 18)))
        self.assertIsNone(data.installation_range(self.req(model, BH2, logger=TEKBOX_M9)))   # never recorded it

    def test_range_fallback(self):
        """without per-installation times: the device's first/last cut to the commissioning dates"""
        model = self.model()
        for d in model["devices"]:
            d["firsts"], d["lasts"] = {}, {}
        rng = data.installation_range(self.req(model, BH, logger=TEKBOX_M9))
        self.assertEqual(rng, (D(2024, 10, 14), D(2024, 10, 18)))       # the device's own days
        r = self.req(model, BH, logger=TEKBOX_M9)
        r.data["devices"] = r.devices[:] = [dict(d, first=None, last=None) for d in r.devices]
        self.assertEqual(data.installation_range(r), (D(2024, 8, 22), D(2026, 9, 1)))  # commissioned..decommissioned


class FullLoadTest(BoreholeCase):
    def test_borehole_stopped_early(self):
        """M9, All loggers, Full: the borehole whose logger stopped early loads its own days (one /raw, /daily for the profile) on a one-year axis, and says so"""
        model = self.model()
        _, r = self.open(model, BH, period=PERIOD, mode="full")
        raws, dailies = self.measurements("raw"), self.measurements("daily")
        self.assertEqual(len(raws), 1)
        self.assertEqual(raws[0].get("deveui"), "feedbeefcafe0001")
        self.assertEqual(raw_window(raws[0]), ("2024-10-14T00:00:00Z", "2024-10-18T23:59:59Z"))
        self.assertEqual([(p["installation"], p["start"][:10], p["end"][:10]) for p in dailies],
                         [(BH, "2024-10-14", "2024-10-18")])
        part = self.part(BH, gt_timeseries.NAME)
        self.assertEqual(len(part["figure"]["data"]), 3)
        self.assertEqual(x_range(part["figure"]), TEKBOX_AXIS)
        self.assertEqual(part["view"]["home_axis"], ["2024-10-14T00:00:00+00:00", "2025-10-13T23:59:59+00:00"])
        self.assertEqual(part["view"]["home"], ["2024-10-14T00:00:00+00:00", "2024-10-18T23:59:59+00:00"])
        self.assertTrue(self.part(BH, gt_profile.NAME)["store"]["keys"])    # the profile: the same days
        info = text_of(r[sid(data.status_id(BH, "info"))]["children"])
        self.assertIn(texts.FULL_SHORT.format(place="at this borehole", start="2024-10-14", end="2024-10-18"), info)
        self.assertNotIn(v2_texts.INFO_FULL_LIMIT, info)
        self.assertIsNone(r[sid(data.status_id(BH, "message"))]["children"])
        heading = text_of(r[sid(data.status_id(BH, "heading"))]["children"])
        self.assertIn("2024-10-14", heading)

    def test_borehole_started_late(self):
        """a borehole whose data runs to the period's end: only its days are loaded, on v2's axis (the period's last year)"""
        model = self.model()
        _, r = self.open(model, BH2, period=PERIOD, mode="full")
        raws = self.measurements("raw")
        self.assertEqual([(p.get("serial"), raw_window(p)) for p in raws],
                         [("12215", ("2026-09-19T00:00:00Z", "2026-09-23T23:59:59Z"))])
        self.assertEqual(x_range(self.part(BH2, gt_timeseries.NAME)["figure"]),
                         ["2025-09-24 00:00:00", "2026-09-23 23:59:59"])
        info = text_of(r[sid(data.status_id(BH2, "info"))]["children"])
        self.assertIn(texts.FULL_SHORT.format(place="at this borehole", start="2026-09-19", end="2026-09-23"), info)

    def test_mast_unchanged(self):
        """the mast (data over the whole period): v2's window, the last year of the period, with v2's note"""
        model = self.model()
        _, r = self.open(model, MAST_M9, period=PERIOD, mode="full")
        raws = self.measurements("raw")
        self.assertEqual([(p.get("serial"), raw_window(p)) for p in raws],
                         [("12215", ("2025-09-24T00:00:00Z", "2026-09-23T23:59:59Z"))])
        info = text_of(r[sid(data.status_id(MAST_M9, "info"))]["children"])
        self.assertIn(v2_texts.INFO_FULL_LIMIT, info)
        self.assertNotIn("Full: ", info.replace(v2_texts.INFO_FULL_LIMIT, ""))

    def test_no_overlap_no_request(self):
        """Full, a period without the borehole's data: no request, the tab's no-data note"""
        model = self.model()
        _, r = self.open(model, BH, period=("2025-01-01", "2026-09-23"), mode="full")
        self.assertEqual(self.measurements(), [])
        msg = text_of(r[sid(data.status_id(BH, "message"))]["children"])
        self.assertIn(texts.TAB_NO_DATA.format(start="2025-01-01", end="2026-09-23"), msg)
        self.assertIsNone(self.part(BH, gt_timeseries.NAME)["view"])
        self.assertTrue(self.part(BH, gt_profile.NAME)["setup"]["hidden"])

    def test_daily_unchanged(self):
        """Daily is unchanged: the whole period (installation=), the tabs share its time axis"""
        model = self.model()
        self.open(model, BH, period=PERIOD)
        dailies = self.measurements("daily")
        self.assertEqual((dailies[0]["start"][:10], dailies[-1]["end"][:10]), PERIOD)
        self.assertEqual(self.measurements("raw"), [])

    def test_key_unchanged(self):
        """the cache key stays (scope, logger, period, mode): a revisit with the same controls makes no request"""
        model = self.model()
        req, _ = self.open(model, BH, period=PERIOD, mode="full")
        self.assertEqual(req["key"], [BH, ALL_M9, PERIOD[0], PERIOD[1], "full"])
        n = len(self.measurements())
        self.open(model, BH, period=PERIOD, mode="full")
        self.assertEqual(len(self.measurements()), n)


class FullZoomTest(BoreholeCase):
    def opened(self, period=PERIOD):
        model = self.model()
        self.open(model, BH, period=period, mode="full")
        self.server.requests.clear()
        return self.part(BH, gt_timeseries.NAME)["view"]

    def graph_patch(self, r):
        return r[sid({"card": gt_timeseries.NAME, "scope": BH, "part": "graph"})]["figure"]

    def test_zoom_clipped_to_data(self):
        """Full zoom over the end of the data: /raw only up to the data's last day"""
        view = self.opened()
        self.zoom(BH, {"xaxis.range[0]": "2024-10-16 00:00:00", "xaxis.range[1]": "2024-11-30 00:00:00"}, view)
        self.assertEqual([raw_window(p) for p in self.measurements("raw")],
                         [("2024-10-16T00:00:00Z", "2024-10-18T23:59:59Z")])

    def test_zoom_outside_data(self):
        """Full zoom or pan to a window without the borehole's data: no request, the traces emptied"""
        view = self.opened()
        r = self.zoom(BH, {"xaxis.range[0]": "2025-01-01 00:00:00", "xaxis.range[1]": "2025-03-01 00:00:00"}, view)
        self.assertEqual(self.measurements(), [])
        xs = [op["params"]["value"] for op in self.graph_patch(r)["operations"] if op["location"][-1] == "x"]
        self.assertEqual(xs, [[], [], []])

    def test_autorange_back_to_year_axis(self):
        """autorange: /raw of the loaded days again, and the one-year axis back (not the data's extent)"""
        view = self.opened()
        r = self.zoom(BH, {"xaxis.autorange": True}, view)
        self.assertEqual([raw_window(p) for p in self.measurements("raw")],
                         [("2024-10-14T00:00:00Z", "2024-10-18T23:59:59Z")])
        ops = {tuple(op["location"]): op["params"]["value"] for op in self.graph_patch(r)["operations"]}
        self.assertEqual(ops[("layout", "xaxis", "range")], TEKBOX_AXIS)
        self.assertIs(ops[("layout", "xaxis", "autorange")], False)
        self.assertIn(("layout", "xaxis", "uirevision"), ops)
        info = text_of(r[sid(data.status_id(BH, "info"))]["children"])
        self.assertIn(texts.FULL_SHORT.format(place="at this borehole", start="2024-10-14", end="2024-10-18"), info)

    def test_autorange_plain(self):
        """autorange when the axis is the loaded window (as v2): no axis change"""
        view = self.opened(period=TEKBOX_DAYS)
        self.assertIsNone(view["home_axis"])
        r = self.zoom(BH, {"xaxis.autorange": True}, view)
        locs = [op["location"] for op in self.graph_patch(r)["operations"]]
        self.assertFalse(any(loc[:2] == ["layout", "xaxis"] for loc in locs))

    def daily_zoom_then_full(self, lo, hi):
        model = self.model()
        self.open(model, BH, period=PERIOD)
        view = self.part(BH, gt_timeseries.NAME)["view"]
        r = self.zoom(BH, {"xaxis.range[0]": lo, "xaxis.range[1]": hi}, view)
        self.key_state[BH]["window"] = r[sid(data.key_id(BH))]["data"]["operations"][0]["params"]["value"]
        self.server.requests.clear()
        self.open(model, BH, period=PERIOD, mode="full")
        return self.part(BH, gt_timeseries.NAME)

    def test_kept_zoom_partly_in_data(self):
        """the Daily/Full switch keeps a zoom that holds some of the data: /raw for that part, the zoom as the axis"""
        part = self.daily_zoom_then_full("2024-10-15 06:00:00", "2024-12-01 00:00:00")
        self.assertEqual([raw_window(p) for p in self.measurements("raw")],
                         [("2024-10-15T06:00:00Z", "2024-10-18T23:59:59Z")])
        self.assertEqual(x_range(part["figure"]), ["2024-10-15 06:00:00", "2024-12-01 00:00:00"])
        self.assertEqual(self.key_state[BH]["window"], ["2024-10-15T06:00:00+00:00", "2024-12-01T00:00:00+00:00"])

    def test_kept_zoom_outside_data(self):
        """a kept zoom without the borehole's data is dropped: the tab's Full window instead"""
        part = self.daily_zoom_then_full("2025-03-01 00:00:00", "2025-05-01 00:00:00")
        self.assertEqual([raw_window(p) for p in self.measurements("raw")],
                         [("2024-10-14T00:00:00Z", "2024-10-18T23:59:59Z")])
        self.assertEqual(x_range(part["figure"]), TEKBOX_AXIS)
        self.assertIsNone(self.key_state[BH]["window"])


class FullCompareTest(CompareCase):
    def test_overlay_lines_up(self):
        """a comparison pick in Full: fetched for the loaded days, drawn on the same one-year axis"""
        model = self.model()
        self.open(model, BH, period=PERIOD, mode="full")
        self.server.requests.clear()
        self.pick(BH, gt_timeseries.NAME, [AIR])
        self.assertEqual([raw_window(p) for p in self.filtered("raw")],
                         [("2024-10-14T00:00:00Z", "2024-10-18T23:59:59Z")])
        fig, view, _ = self.drawn(BH, gt_timeseries.NAME)
        n = len(view["base"]["px"])
        self.assertEqual(x_range(fig, f"xaxis{n + 1}"), TEKBOX_AXIS)
        self.assertEqual(x_range(fig), TEKBOX_AXIS)
        self.assertEqual(fig["layout"]["xaxis"]["matches"], f"x{n + 1}")
        # autorange of the composed figure puts the axis back on every row
        r = self.zoom(BH, {"xaxis.autorange": True}, view)
        ops = {tuple(op["location"]): op["params"]["value"]
               for op in r[sid({"card": gt_timeseries.NAME, "scope": BH, "part": "graph"})]["figure"]["operations"]}
        for name in ["xaxis"] + [f"xaxis{i}" for i in range(2, n + 2)]:
            self.assertEqual(ops[("layout", name, "range")], TEKBOX_AXIS, name)
        self.assertTrue(timeseries.MAX_COMPARE)


class DevicesFullTest(BoreholeCase):
    def test_device_range(self):
        """Recording devices, Full: the picked device's own days (the Tekbox: 2024-10-14..18), on a one-year axis"""
        model = self.model()
        _, r = self.open(model, tabs.DEVICES, logger=TEKBOX_M9, period=PERIOD, mode="full")
        raws = self.measurements("raw")
        self.assertEqual([(p["deveui"], raw_window(p)) for p in raws],
                         [("feedbeefcafe0001", ("2024-10-14T00:00:00Z", "2024-10-18T23:59:59Z"))])
        part = self.part(tabs.DEVICES, devices.NAME)
        self.assertEqual(x_range(part["figure"]), TEKBOX_AXIS)
        info = text_of(r[sid(data.status_id(tabs.DEVICES, "info"))]["children"])
        self.assertIn(texts.FULL_SHORT.format(place="from this device", start="2024-10-14", end="2024-10-18"), info)
        self.assertEqual(card_id(devices.NAME, tabs.DEVICES, "graph")["scope"], tabs.DEVICES)


if __name__ == "__main__":
    unittest.main()
