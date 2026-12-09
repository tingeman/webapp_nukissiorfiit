"""The annual trumpet figure of a borehole (v3, PLAN_v3-layout_COMPLETE.md T4), pypf style.

``trumpet_figure``, ``coverage_text``, ``legend_title``, ``year_band`` and ``empty_figure``
are ported from webapp_grl_tsp/app/figures.py (8fd8a78, 2026-11-14) with only the imports and
the texts changed (texts: the TR_ block below, as webapp_grl_tsp/app/texts.py). Keep the two
copies in step. The computation is ``v2.trumpet`` (itself a port of webapp_grl_tsp/app/
trumpet.py, f71f219, the version that webapp_grl_tsp's figures.py uses at 8fd8a78).

    trumpet_figure(t, station, x_range, depth_max, style=TRUMPET_STYLE) -> go.Figure of one
                                                   ``trumpet.trumpet()`` dict
    year_band(year)                                -> (shape, annotation) of a hydrological year
    coverage_text(t), legend_title(t, station)     -> the legend's texts
    daily_data(selected)                           -> v2.trumpet.DailyData of Selected DailySeries
    trumpets(selected) / trumpets_from_payloads(payloads) -> v2.trumpet.all_trumpets() structure

Size, margins and font sizes (PLAN_v3-trumpet.md T8): ``trumpet_figure``'s height, ``margin``,
tick label, axis title, legend and legend title font sizes come from its ``style`` argument,
``v3.plots.style.TRUMPET_STYLE`` by default (``TR_HEIGHT`` is its height), not from the
constants of the webapp_grl_tsp copy (600 px, ``margin=dict(l=70, r=20, t=70, b=20)``, layout
font 13, legend and legend title 13: ``TRUMPET_STYLE``'s fonts and margin, at 450 px since
T8); the rest of the figure is the port's.

The v3 profile is aligned with ``trumpet_figure`` (PLAN_v3-trumpet.md T6): its style
(``style.PROFILE_STYLE``) has the same height and margins (both derive from
``style.SQUARE_BASE``), and its depth padding (``v3.plots.DEPTH_PAD``) equals this figure's
``* 1.05``; change them together (the tests check). The v3 trumpet card passes the common
depth (``v3.plots.common_depth``) as ``depth_max``.

v3 only (PLAN_v3-trumpet.md T3): ``time_band(year, lo, hi, y0)``, the band of ``year_band``
as the borehole time series card draws it (v3/cards/gt_timeseries.py, ``marks``): named
(``BAND_NAME``, ``BAND_LABEL_NAME``: the card finds them by name, never by index), clipped to
the x extent of the figure's data (``lo``, ``hi``), so that an autoranged x axis does not
widen to the band (Plotly counts shapes and annotations in the autorange; webapp_grl_tsp's
figure has a fixed range), from ``y0`` (paper: the bottom of the ground temperature rows) to
the top, its label inside the band just below the top edge (``BAND_LABEL_INSIDE``). Data reaching the year's last day (31 July, 00:00 or later: a daily value sits at
00:00 of its day) reach the year's end: the band then ends on 1 August, as a whole year's
(the axis widens by less than a day). Its browser twin is ``v3.cards.trumpet.BAND_FN``.

``daily_data`` builds the trumpet input from daily ground temperatures already fetched
(``api_client.ground_temperature`` of a DailyResult or of ``join.join``: the trumpet card's own
/daily of the installation's record, v3/cards/trumpet.py); days recorded by two loggers of a
joined series are merged (counts summed, mean weighted by count, min of the mins, max of the
maxes), as ``trumpet.parse_daily`` merges chunks.
"""
from __future__ import annotations

import numpy as np
import plotly.graph_objects as go

from v2 import trumpet as v2_trumpet

from .style import TRUMPET_STYLE, PlotStyle

# ---- user-visible texts (as webapp_grl_tsp/app/texts.py; move to v3.texts when it exists) ------
TR_XAXIS = "Temperature [°C]"
TR_YAXIS = "Depth [m]"
TR_MAX = "Maximum"
TR_MIN = "Minimum"
TR_MEAN = "Average"
TR_HOVER = "{name}: %{{x:.2f}} °C at %{{y:g}} m<extra></extra>"
TR_ACTIVE = "Active layer"
TR_PERMAFROST = "Permafrost"
TR_HOLE = "Hole: {station}"
TR_PERIOD = "Period: {period}"
TR_ALT = "ALT: {alt:.2f} m"
TR_ALT_NA = "ALT: n/a"
TR_TZAA = "T<sub>zaa</sub>: {temperature:.1f} °C @ {depth:.1f} m"
TR_T = "T: {temperature:.1f} °C @ {depth:.1f} m"
TR_COVERAGE = "Coverage: {coverage} %"
TR_MODE_EXTREMES = "Values: daily extremes"
TR_EMPTY = "No trumpet curve: no data loaded."
TR_EMPTY_YEAR = "No data in {period}."

FONT = ("system-ui, -apple-system, 'Segoe UI', Roboto, 'Helvetica Neue', Arial, "
        "'Noto Sans', 'Liberation Sans', sans-serif")
INK = "#212529"
MUTED = "#6c757d"
ACCENT_BAND = "rgba(29, 79, 145, 0.10)"     # the page accent (#1d4f91), light

# pypf / matplotlib colours: 'r', 'b', 'g', the active layer and permafrost patches
MAX_COLOR = "#ff0000"
MIN_COLOR = "#0000ff"
MEAN_COLOR = "#008000"
ACTIVE_LAYER = "#FFE4E4"
PERMAFROST = "#99CCFF"
GRID = "#9e9e9e"

TR_HEIGHT = TRUMPET_STYLE.height        # webapp_grl_tsp: 600 (T8: from the style)


def _base_layout(height: int) -> dict:
    return dict(
        template="none",
        height=height,
        font=dict(family=FONT, size=13, color=INK),
        paper_bgcolor="white",
        plot_bgcolor="white",
        hoverlabel=dict(font=dict(family=FONT)),
    )


def empty_figure(message: str, height: int = TR_HEIGHT) -> go.Figure:
    fig = go.Figure()
    fig.update_layout(
        **_base_layout(height),
        xaxis=dict(visible=False), yaxis=dict(visible=False),
        margin=dict(l=20, r=20, t=20, b=20),
        annotations=[dict(text=message, x=0.5, y=0.5, xref="paper", yref="paper",
                          showarrow=False, font=dict(size=15, color=MUTED))],
    )
    return fig


def year_band(year: int | None) -> tuple[dict, dict]:
    """(shape, annotation) marking the hydrological year ``year`` in the time series. With
    year None both are invisible (they keep their place: index 0 of shapes/annotations)."""
    if year is None:
        return (dict(type="rect", xref="x", yref="paper", x0=None, x1=None, y0=0, y1=1,
                     visible=False, line=dict(width=0), fillcolor=ACCENT_BAND, layer="below"),
                dict(text="", visible=False, x=None, y=1, xref="x", yref="paper", showarrow=False))
    x0, x1 = f"{year}-08-01", f"{year + 1}-08-01"
    shape = dict(type="rect", xref="x", yref="paper", x0=x0, x1=x1, y0=0, y1=1, visible=True,
                 line=dict(width=0), fillcolor=ACCENT_BAND, layer="below")
    label = dict(text=f"{year}–{year + 1}", visible=True, x=f"{year + 1}-02-01", y=1,
                 xref="x", yref="paper", yanchor="bottom", showarrow=False,
                 font=dict(size=11, color=MUTED))
    return shape, label


# ---- the band in the v3 time series (v3 only, not in webapp_grl_tsp) ------------------------

BAND_NAME = "trumpet-year"              # the band's shape in the borehole time series
BAND_LABEL_NAME = "trumpet-year-label"  # its label (annotation)
# the label sits inside the band, just below the plot's top edge (year_band puts it above the
# edge, where it collides with the logger-change labels of the time series)
BAND_LABEL_INSIDE = {"yanchor": "top", "yshift": -2}


def time_text(value) -> str:
    """A Plotly date ("2024-08-01", "2024-08-01T06:00:00", "2024-08-01 06:00:00.5") as
    "YYYY-MM-DD HH:MM:SS", so that two of them compare as text."""
    s = str(value).replace("T", " ")
    if len(s) == 10:
        s += " 00:00:00"
    return s[:19]


def time_band(year, lo: str | None, hi: str | None, y0: float = 0.0) -> tuple[dict, dict] | None:
    """(shape, label) of hydrological year ``year`` in the v3 time series (see the module
    docstring), or None: no year, no extent, or the year outside [``lo``, ``hi``]
    (``time_text`` strings). The style is ``year_band``'s. A ``hi`` on the year's last day
    (``YYYY-07-31 00:00:00`` or later) counts as reaching its end (a daily value sits at 00:00
    of its day). A band cut by the extent is labelled at its (cut) right end, right-aligned,
    so that the label stays over the data too; a whole one as ``year_band`` (1 February,
    centred)."""
    if year is None or lo is None or hi is None:
        return None
    y = int(year)
    shape, label = year_band(y)
    start, end = time_text(shape["x0"]), time_text(shape["x1"])
    last_day = f"{y + 1}-07-31 00:00:00"
    x0, x1 = max(start, lo), (end if hi >= last_day else min(end, hi))
    if x0 >= x1:
        return None
    shape = dict(shape, x0=x0, x1=x1, y0=y0, name=BAND_NAME)
    label = dict(label, name=BAND_LABEL_NAME, **BAND_LABEL_INSIDE)
    if (x0, x1) != (start, end):
        label.update(x=x1, xanchor="right")
    return shape, label


# ---- trumpet ------------------------------------------------------------------------------

def coverage_text(t: dict) -> str:
    """'63' or '5–37': the per-depth coverage of a year (valid days / days of the year) in
    %, as a range over the depths."""
    days = t.get("days_in_year") or 365
    vals = sorted({round(100 * n / days) for n in t.get("valid_days") or []})
    if not vals:
        return "0"
    return str(vals[0]) if len(vals) == 1 else f"{vals[0]}–{vals[-1]}"


def legend_title(t: dict, station: str) -> str:
    lines = [TR_HOLE.format(station=station), TR_PERIOD.format(period=t["period"])]
    lines.append(TR_ALT.format(alt=t["alt"]) if t.get("alt") is not None else TR_ALT_NA)
    z = t.get("zaa")
    if z:
        lines.append((TR_TZAA if z["exact"] else TR_T).format(
            temperature=z["temperature"], depth=z["depth"]))
    if not t.get("complete"):
        lines.append(TR_COVERAGE.format(coverage=coverage_text(t)))
    if t.get("mode") == "extremes":
        lines.append(TR_MODE_EXTREMES)
    return "<br>".join(lines)


def trumpet_figure(t: dict | None, station: str, x_range: list | None,
                   depth_max: float | None, style: PlotStyle = TRUMPET_STYLE) -> go.Figure:
    """The trumpet curve of one year (a trumpet.trumpet() dict), pypf style. The axes come
    from the whole loaded record (x_range of the mode, depth_max), so they do not change
    while sliding through the years. Height, margins and font sizes: ``style`` (v3, T8)."""
    if t is None:
        return empty_figure(TR_EMPTY, style.height)
    x_lo, x_hi = x_range or [-30, 20]
    y_max = (depth_max or 1.0) * 1.05
    fig = go.Figure()
    for key, name, color in (("max", TR_MAX, MAX_COLOR), ("min", TR_MIN, MIN_COLOR),
                             ("mean", TR_MEAN, MEAN_COLOR)):
        fig.add_trace(go.Scatter(
            x=t[key], y=t["depths"], name=name, mode="lines+markers",
            line=dict(color=color, width=2), marker=dict(color=color, size=5),
            hovertemplate=TR_HOVER.format(name=name)))

    shapes = [dict(type="line", xref="x", yref="paper", x0=0, x1=0, y0=0, y1=1,
                   line=dict(color="black", width=1.5, dash="dash"), layer="between")]
    annotations = []
    alt = t.get("alt")
    if alt is not None:
        shapes[:0] = [
            dict(type="rect", xref="paper", yref="y", x0=0, x1=1, y0=0, y1=alt,
                 fillcolor=ACTIVE_LAYER, line=dict(width=0), layer="below"),
            dict(type="rect", xref="paper", yref="y", x0=0, x1=1, y0=alt, y1=y_max,
                 fillcolor=PERMAFROST, line=dict(width=0), layer="below"),
            dict(type="line", xref="paper", yref="y", x0=0, x1=1, y0=alt, y1=alt,
                 line=dict(color="black", width=1), layer="below"),
        ]
        annotations = [
            dict(text=TR_ACTIVE, xref="paper", yref="y", x=0.98, y=alt, xanchor="right",
                 yanchor="bottom", yshift=3, showarrow=False, font=dict(size=15)),
            dict(text=TR_PERMAFROST, xref="paper", yref="y", x=0.98, y=alt,
                 xanchor="right", yanchor="top", yshift=-3, showarrow=False, font=dict(size=15)),
        ]
    if not t["depths"]:
        annotations.append(dict(text=TR_EMPTY_YEAR.format(period=t["period"]), x=0.5,
                                y=0.5, xref="paper", yref="paper", showarrow=False,
                                font=dict(size=15, color=MUTED)))
    axis = dict(showgrid=True, gridcolor=GRID, gridwidth=1, zeroline=False, showline=True,
                linecolor="black", mirror=True, ticks="outside", tickcolor="black")
    fig.update_layout(
        **_base_layout(style.height),
        margin=style.margin.as_dict(),
        xaxis=dict(axis, **style.axis_fonts(TR_XAXIS), side="top", range=[x_lo, x_hi]),
        yaxis=dict(axis, **style.axis_fonts(TR_YAXIS), range=[y_max, 0]),
        legend=dict(x=0.015, y=0.015, xanchor="left", yanchor="bottom",
                    bgcolor="rgba(255,255,255,0.8)", bordercolor="#c8c8c8", borderwidth=1,
                    **style.legend_fonts(legend_title(t, station)),
                    itemclick=False, itemdoubleclick=False),
        shapes=shapes,
        annotations=annotations,
        hovermode="closest",
        uirevision=f"{station}|{t.get('mode')}",
    )
    return fig


# ---- input from the tab's daily data (v3 only, not in webapp_grl_tsp) ------------------------

def daily_data(selected: list) -> v2_trumpet.DailyData:
    """The trumpet input (``v2.trumpet.DailyData``) of ground temperature ``api_client.Selected``
    items with a DailySeries each (shallow to deep, as ``api_client.ground_temperature``
    returns them; joined series too). Items without data, or with a depth already taken by an
    earlier item, are left out (``trumpet.ground_sensors``' rule)."""
    items, taken = [], set()
    for s in selected:
        rz = (s.series.details or {}).get("relative_z")
        if rz is None or not len(s.series.time):
            continue
        depth = round(0.0 - float(rz), 6)
        if depth < 0 or depth in taken:
            continue
        taken.add(depth)
        items.append((depth, s))
    items.sort(key=lambda ds: ds[0])
    if items:
        days = np.unique(np.concatenate([s.series.time.astype("datetime64[D]") for _, s in items]))
    else:
        days = np.array([], dtype="datetime64[D]")
    n, m = len(items), len(days)
    count = np.zeros((n, m), dtype=np.int64)
    wsum = np.zeros((n, m))
    vmin = np.full((n, m), np.inf)
    vmax = np.full((n, m), -np.inf)
    for r, (_, s) in enumerate(items):
        ser = s.series
        j = np.searchsorted(days, ser.time.astype("datetime64[D]"))
        cnt = np.asarray(ser.count, dtype=np.int64)
        mean = np.asarray(ser.mean, dtype=float)
        np.add.at(count[r], j, cnt)
        np.add.at(wsum[r], j, mean * cnt)
        np.minimum.at(vmin[r], j, np.asarray(ser.min, dtype=float))
        np.maximum.at(vmax[r], j, np.asarray(ser.max, dtype=float))
    has = count > 0
    with np.errstate(invalid="ignore", divide="ignore"):
        mean = np.where(has, wsum / np.where(has, count, 1), np.nan)
    return v2_trumpet.DailyData(
        days=days, keys=tuple(s.key for _, s in items),
        depths=np.array([d for d, _ in items], dtype=float),
        mean=mean, min=np.where(has, vmin, np.nan), max=np.where(has, vmax, np.nan), count=count)


def trumpets(selected: list) -> dict:
    """``v2.trumpet.all_trumpets`` of ``daily_data(selected)``: every year, both modes."""
    return v2_trumpet.all_trumpets(daily_data(selected))


def trumpets_from_payloads(payloads) -> dict:
    """``v2.trumpet.all_trumpets`` of /api/v2/measurements/daily payloads (``DailyResult.payloads``)."""
    return v2_trumpet.all_trumpets(v2_trumpet.parse_daily(payloads))
