"""Unit tests of the pure figure builders of the v3 page (app/v3/plots/, docs/plan/
PLAN_v3-layout_COMPLETE.md T4): time series rows with the comparison row, generic line panels, the
profile store and the trumpet figure. Synthetic API payloads (the shapes of
/api/v2/measurements/daily and /raw) are parsed with the v2 functions, so the builders get the
same input as on the page; no Dash, no HTTP. Each test's docstring is its name in the test
output ("unit: v3_plots: <docstring>")."""
import datetime as dt
import math
import unittest

import support  # noqa: F401  (sets up sys.path)

from v2 import api_client, figures, texts  # noqa: E402
from v2 import trumpet as v2_trumpet  # noqa: E402
from v3.plots import lines, profile, timeseries, trumpet  # noqa: E402
from v3.plots import DEPTH_PAD  # noqa: E402

UTC = dt.timezone.utc
START = dt.date(2021, 8, 1)
DAYS = 800                      # 2021-08-01 .. 2023-10-09: hydrological years 2021 and 2022 complete
DEPTHS = [0.5, 1.0, 2.0, 5.0]


def _col(key, name, unit, datatype, sensor, relative_z=None):
    c = {"key": key, "timeseries_name": name, "unit": unit, "datatype": datatype, "sensor_name": sensor}
    if relative_z is not None:
        c["relative_z"] = relative_z
    return c


COLUMNS = (
    [_col(f"gt{i}", "GroundTemperature", "C", "Temperature", f"GroundTemp{i:02d}", -d)
     for i, d in enumerate(DEPTHS, start=1)]
    + [_col("air", "AirTemp", "C", "Temperature", "Weather Sensor", 2.0),
       _col("x", "XAngle", "deg", "Angle", "Inclinometer", 0.5),
       _col("y", "YAngle", "deg", "Angle", "Inclinometer", 0.5),
       _col("bat", "BatteryVoltage", "V", "Voltage", "BatteryVoltage", 4.0),
       _col("wind", "WindSpeed", "m/s", "Speed", "Anemometer", 3.0)]
)


def _value(key, day: int) -> float:
    season = math.sin(2 * math.pi * (day - 80) / 365.25)
    if key.startswith("gt"):
        d = DEPTHS[int(key[2:]) - 1]
        return round(-3.0 + 8.0 * math.exp(-d / 1.5) * season, 3)
    return {"air": 10 * season, "x": 0.4 + 0.001 * day, "y": -0.3, "bat": 13.0 - 0.001 * day,
            "wind": 5.0 + season}[key]


def daily_payload(days=DAYS, gap=None):
    """A /daily payload over ``days`` days from START; ``gap`` (lo, hi): day indices without data."""
    time = [(START + dt.timedelta(days=i)).isoformat() for i in range(days)]
    vals = {"mean": [], "min": [], "max": [], "count": []}
    for c in COLUMNS:
        mean = [_value(c["key"], i) for i in range(days)]
        if gap:
            mean = [None if gap[0] <= i < gap[1] else v for i, v in enumerate(mean)]
        vals["mean"].append(mean)
        vals["min"].append([None if v is None else v - 0.5 for v in mean])
        vals["max"].append([None if v is None else v + 0.5 for v in mean])
        vals["count"].append([0 if v is None else 24 for v in mean])
    return {"time": time, "columns": COLUMNS, "values": vals}


def raw_payload(hours=72):
    t0 = dt.datetime(2022, 1, 1, tzinfo=UTC)
    time = [(t0 + dt.timedelta(hours=h)).strftime("%Y-%m-%dT%H:%M:%SZ") for h in range(hours)]
    values = [[_value(c["key"], h // 24) + 0.01 * h for h in range(hours)] for c in COLUMNS]
    return {"time": time, "columns": COLUMNS, "values": values}


def daily_series(**kw):
    return api_client._daily_series([daily_payload(**kw)])


RAW_WINDOW = (dt.datetime(2022, 1, 1, tzinfo=UTC), dt.datetime(2022, 1, 4, tzinfo=UTC))


def x_axes(fig):
    return sorted(k for k in fig.layout.to_plotly_json() if k.startswith("xaxis"))


def matched_to(fig):
    """The set of axes the x axes are matched to (one element: all linked)."""
    out = set()
    for k in x_axes(fig):
        ax = fig.layout[k]
        out.add(ax.matches or ("x" + k[len("xaxis"):]))
    return out


# ---- timeseries ------------------------------------------------------------------------------

class TimeseriesTest(unittest.TestCase):
    def setUp(self):
        self.series = daily_series()
        self.rows = timeseries.rows(self.series, keys=["ground"])

    def test_no_comparison_is_v2(self):
        """timeseries.figure without comparison series equals v2 figures.data_figure (daily and raw)"""
        a = timeseries.figure(self.rows, "daily", "r")
        b = figures.data_figure(self.rows, "daily", "r")
        self.assertEqual(a[0].to_plotly_json(), b[0].to_plotly_json())
        self.assertEqual(a[1:], b[1:])
        raw = api_client._raw_series([raw_payload()])
        rrows = timeseries.rows(raw)
        a = timeseries.figure(rrows, "raw", "r", window=RAW_WINDOW)
        b = figures.data_figure(rrows, "raw", "r", window=RAW_WINDOW)
        self.assertEqual(a[0].to_plotly_json(), b[0].to_plotly_json())
        self.assertEqual(a[1:], b[1:])

    def test_rows_filter(self):
        """timeseries.rows filters by row key and key prefix, in page order"""
        all_keys = [r.key for r in timeseries.rows(self.series)]
        self.assertEqual(all_keys[0], "ground")
        picked = timeseries.rows(self.series, keys=["battery", "inclination:"])
        self.assertEqual([r.key for r in picked], [k for k in all_keys if k == "battery" or k.startswith("inclination:")])
        self.assertEqual(len(picked), 3)

    def test_one_comparison_row(self):
        """one comparison series adds one row at the bottom, x axes linked, no right-hand axis"""
        air = api_client.weather(self.series, "AirTemp")
        fig, keys, _ = timeseries.figure(self.rows, "daily", "r", comparison=air)
        self.assertEqual(len(x_axes(fig)), 2)
        self.assertEqual(len(matched_to(fig)), 1)
        self.assertEqual(keys[-1], "air")
        self.assertNotIn("yaxis3", fig.layout.to_plotly_json())
        names = [a.name for a in fig.layout.annotations]
        self.assertEqual(names[-1], "row:compare")
        self.assertEqual(fig.layout.annotations[-1].text,
                         texts.ROW_DAILY.format(title=timeseries.COMPARE_TITLE.format(names="AirTemp")))
        self.assertEqual(fig.data[-1].xaxis, "x2")

    def test_two_units_right_axis(self):
        """two comparison series with different units: the second on a right-hand y axis of the comparison row"""
        cmp_ = api_client.weather(self.series, "AirTemp") + api_client.battery(self.series)
        fig, keys, _ = timeseries.figure(self.rows, "daily", "r", comparison=cmp_)
        lay = fig.layout
        self.assertEqual(len(x_axes(fig)), 2)
        self.assertEqual(lay.yaxis3.overlaying, "y2")
        self.assertEqual(lay.yaxis3.side, "right")
        self.assertEqual(lay.yaxis3.anchor, "x2")
        self.assertEqual(lay.yaxis3.title.text, "V")
        self.assertEqual(lay.yaxis2.title.text, "°C")
        self.assertEqual(fig.data[-1].yaxis, "y3")
        self.assertEqual(fig.data[-2].yaxis, "y2")
        self.assertEqual(keys[-2:], ["air", "bat"])
        # the comparison row's legend: inside the row, top left, one line, at the row's top
        self.assertEqual((lay.legend2.orientation, lay.legend2.x, lay.legend2.xanchor), ("h", 0.005, "left"))
        self.assertEqual(lay.legend2.y, lay.yaxis2.domain[1])
        self.assertEqual(len(timeseries.all_rows(self.rows, cmp_)), 2)

    def test_two_same_unit_one_axis(self):
        """two comparison series with the same unit share the comparison row's left axis"""
        cmp_ = api_client.inclination(self.series)
        fig, _, _ = timeseries.figure(self.rows, "daily", "r", comparison=cmp_)
        self.assertNotIn("yaxis3", fig.layout.to_plotly_json())
        self.assertEqual({t.yaxis for t in fig.data[-2:]}, {"y2"})
        self.assertTrue(fig.data[-1].showlegend)

    def test_comparison_limits(self):
        """more than two comparison series is an error; comparison series without data add no row"""
        many = api_client.inclination(self.series) + api_client.battery(self.series)
        with self.assertRaises(ValueError):
            timeseries.figure(self.rows, "daily", "r", comparison=many)
        empty = api_client._daily_series([daily_payload(days=0)])
        self.assertIsNone(timeseries.comparison_row(api_client.battery(empty)))
        fig, _, _ = timeseries.figure(self.rows, "daily", "r", comparison=api_client.battery(empty))
        self.assertEqual(len(x_axes(fig)), 1)

    def test_raw_comparison(self):
        """raw mode: the comparison row is thinned to the same window and linked"""
        raw = api_client._raw_series([raw_payload()])
        rrows = timeseries.rows(raw, keys=["ground"])
        cmp_ = api_client.weather(raw, "AirTemp") + api_client.battery(raw)
        fig, keys, _ = timeseries.figure(rrows, "raw", "r", comparison=cmp_, window=RAW_WINDOW)
        self.assertEqual(len(matched_to(fig)), 1)
        self.assertEqual(fig.data[-1].yaxis, "y3")
        self.assertEqual(len(fig.data[-1].x), 72)
        self.assertEqual(keys, [s.key for s in rrows[0].items] + ["air", "bat"])

    def test_empty_input(self):
        """no rows and no comparison: v2's empty figure; only comparison series: one row"""
        fig, keys, bins = timeseries.figure([], "daily", "r")
        self.assertEqual((keys, bins), ([], None))
        self.assertEqual(fig.layout.annotations[0].text, texts.FIGURE_EMPTY)
        fig, keys, _ = timeseries.figure([], "daily", "r", comparison=api_client.battery(self.series))
        self.assertEqual(keys, ["bat"])


# ---- lines -----------------------------------------------------------------------------------

class LinesTest(unittest.TestCase):
    def test_panels_by_unit_group(self):
        """lines.panels: one panel per quantity, inclination X/Y in one panel, other series by datatype and unit"""
        panels = lines.panels(daily_series())
        self.assertEqual([p.key for p in panels],
                         ["ground", "air", "inclination", "battery", "other:Speed:m/s"])
        incl = panels[2]
        self.assertEqual([s.key for s in incl.items], ["x", "y"])
        self.assertTrue(panels[0].tall)
        self.assertEqual(panels[-1].title, lines.PANEL_OTHER.format(name="Speed", unit="m/s"))

    def test_daily_bands(self):
        """daily line panels: a min/max band behind every mean line, keyed None, linked x"""
        panels = lines.panels(daily_series())
        n_series = sum(len(p.items) for p in panels)
        fig, keys, _ = lines.figure(panels, "daily", "r")
        self.assertEqual(len(fig.data), 2 * n_series)
        self.assertEqual(keys[:n_series], [None] * n_series)
        self.assertEqual(keys[n_series:], [s.key for p in panels for s in p.items])
        bands, means = fig.data[:n_series], fig.data[n_series:]
        self.assertTrue(all(b.fill == "toself" and b.showlegend is False for b in bands))
        for b, m in zip(bands, means):
            self.assertEqual((b.xaxis, b.yaxis, b.legendgroup), (m.xaxis, m.yaxis, m.legendgroup))
        self.assertEqual(len(x_axes(fig)), len(panels))
        self.assertEqual(len(matched_to(fig)), 1)

    def test_band_breaks_at_gaps(self):
        """the band is one closed polygon per gap-free piece of the daily series"""
        d = figures.daily_trace_data(daily_series(days=30, gap=(10, 15))["bat"])
        x, y = timeseries.band_xy(d)
        self.assertEqual(x.count(None), 1)
        i = x.index(None)
        self.assertEqual(len(x[:i]), 2 * 10)
        self.assertEqual(len(x[i + 1:]), 2 * 15)
        self.assertEqual(y[0], d["max"][0])
        self.assertEqual(y[i - 1], d["min"][0])

    def test_raw_no_bands(self):
        """raw line panels: one thinned line per series, no bands"""
        raw = api_client._raw_series([raw_payload()])
        panels = lines.panels(raw)
        fig, keys, _ = lines.figure(panels, "raw", "r", window=RAW_WINDOW)
        self.assertEqual(len(fig.data), sum(len(p.items) for p in panels))
        self.assertNotIn(None, keys)

    def test_lines_comparison(self):
        """line panels take a comparison row too (bands included)"""
        s = daily_series()
        panels = [p for p in lines.panels(s) if p.key == "inclination"]
        fig, keys, _ = lines.figure(panels, "daily", "r", comparison=api_client.battery(s))
        self.assertEqual(len(x_axes(fig)), 2)
        self.assertEqual(keys, [None, None, None, "x", "y", "bat"])

    def test_lines_empty(self):
        """no series: no panels and v2's empty figure"""
        self.assertEqual(lines.panels({}), [])
        fig, keys, _ = lines.figure([], "daily", "r")
        self.assertEqual(keys, [])
        self.assertEqual(fig.layout.annotations[0].text, texts.FIGURE_EMPTY)


# ---- profile ---------------------------------------------------------------------------------

class ProfileTest(unittest.TestCase):
    def test_store(self):
        """profile.store: v2's store with the drawing template, change shapes and source"""
        sel = api_client.ground_temperature(daily_series(days=60))
        st = profile.store(sel, "SIS2024-03|all", source={"mast": "9"})
        self.assertTrue(profile.has_profile(st))
        self.assertEqual(st["depths"], DEPTHS)
        self.assertEqual(st["n"], 60)
        self.assertEqual(st["draw"]["layout"]["uirevision"], "SIS2024-03|all")
        self.assertEqual(st["shapes"], [])
        self.assertEqual(st["source"], {"mast": "9"})
        self.assertEqual(profile.last_day(st), profile.day_number(START + dt.timedelta(days=59)))

    def test_store_positive_depths(self):
        """T7: profile.store's labels are the positive depths ("0.10 m", the hover text) and its template has the titles with square brackets and a reversed (positive) depth axis; v2's store and template of the same data are unchanged (labels "-0.10 m", round brackets, negative-down axis)"""
        from v2 import figures as v2_figures
        from v2 import profile as v2_profile
        sel = api_client.ground_temperature(daily_series(days=60))
        st = profile.store(sel, "s")
        v2_st = v2_profile.store_data(sel, "s")
        self.assertEqual(st["labels"], [f"{d:.2f} m" for d in DEPTHS])
        self.assertEqual(v2_st["labels"], [s.label for s in sel])
        self.assertTrue(all(label.startswith("-") for label in v2_st["labels"]))
        self.assertEqual({k: v for k, v in st.items() if k not in ("labels", "draw", "shapes", "source")},
                         {k: v for k, v in v2_st.items() if k != "labels"})
        lay, v2_lay = st["draw"]["layout"], v2_figures.profile_spec(v2_st, "s")["layout"]
        self.assertEqual((lay["xaxis"]["title"]["text"], lay["yaxis"]["title"]["text"]), ("Temperature [°C]", "Depth [m]"))
        self.assertEqual((v2_lay["xaxis"]["title"]["text"], v2_lay["yaxis"]["title"]["text"]),
                         ("Temperature (°C)", "Depth (m)"))
        self.assertEqual(lay["yaxis"]["range"], [DEPTH_PAD * max(DEPTHS), 0])
        self.assertEqual(v2_lay["yaxis"]["range"], [-1.08 * max(DEPTHS), 0])
        self.assertEqual(lay["xaxis"]["range"], v2_lay["xaxis"]["range"])
        self.assertEqual(st["draw"]["traces"], v2_figures.profile_spec(v2_st, "s")["traces"])

    def test_store_empty(self):
        """profile.store without data: v2's empty store, no template"""
        st = profile.store([], "x")
        self.assertFalse(profile.has_profile(st))
        self.assertNotIn("draw", st)


# ---- trumpet ---------------------------------------------------------------------------------

class TrumpetTest(unittest.TestCase):
    def test_figure_from_payload(self):
        """the trumpet figure builds from a parsed daily payload: max/min/mean against depth, legend texts"""
        tr = trumpet.trumpets_from_payloads([daily_payload()])
        self.assertEqual(tr["years"], [2021, 2022, 2023])
        year = tr["default_year"]
        self.assertEqual(year, 2022)
        t = tr["means"][str(year)]
        fig = trumpet.trumpet_figure(t, "SIS2024-03", tr["x_range"]["means"], tr["depth_max"])
        self.assertEqual([d.name for d in fig.data], [trumpet.TR_MAX, trumpet.TR_MIN, trumpet.TR_MEAN])
        self.assertEqual(list(fig.data[0].y), DEPTHS)
        self.assertEqual(fig.layout.yaxis.range, (DEPTHS[-1] * 1.05, 0))
        title = fig.layout.legend.title.text
        self.assertIn(trumpet.TR_HOLE.format(station="SIS2024-03"), title)
        self.assertIn(trumpet.TR_PERIOD.format(period="2022-2023"), title)
        if t["alt"] is not None:
            self.assertEqual([a.text for a in fig.layout.annotations], [trumpet.TR_ACTIVE, trumpet.TR_PERMAFROST])

    def test_daily_data_matches_payload(self):
        """trumpet.daily_data of Selected daily series gives the same trumpets as parsing the payload"""
        payload = daily_payload()
        a = trumpet.trumpets(api_client.ground_temperature(api_client._daily_series([payload])))
        b = v2_trumpet.all_trumpets(v2_trumpet.parse_daily([payload]))
        self.assertEqual(a, b)

    def test_empty(self):
        """trumpet figure without data: the placeholder; a year without depths: its note"""
        fig = trumpet.trumpet_figure(None, "h", None, None)
        self.assertEqual(fig.layout.annotations[0].text, trumpet.TR_EMPTY)
        self.assertEqual(trumpet.trumpets([])["years"], [])
        t = {"period": "2020-2021", "depths": [], "max": [], "min": [], "mean": [], "alt": None,
             "zaa": None, "complete": False, "valid_days": [], "days_in_year": 365, "mode": "means"}
        fig = trumpet.trumpet_figure(t, "h", None, None)
        self.assertEqual(fig.layout.annotations[-1].text, trumpet.TR_EMPTY_YEAR.format(period="2020-2021"))
        self.assertIn(trumpet.TR_COVERAGE.format(coverage="0"), fig.layout.legend.title.text)

    def test_year_band(self):
        """year_band marks the hydrological year (August to July); None hides it"""
        shape, label = trumpet.year_band(2022)
        self.assertEqual((shape["x0"], shape["x1"]), ("2022-08-01", "2023-08-01"))
        self.assertEqual(label["text"], "2022–2023")
        shape, label = trumpet.year_band(None)
        self.assertFalse(shape["visible"])
        self.assertFalse(label["visible"])

    def test_coverage_text(self):
        """coverage_text: one value or a range of per-depth coverage percentages"""
        self.assertEqual(trumpet.coverage_text({"days_in_year": 365, "valid_days": [365, 365]}), "100")
        self.assertEqual(trumpet.coverage_text({"days_in_year": 365, "valid_days": [18, 135]}), "5–37")


if __name__ == "__main__":
    unittest.main()
