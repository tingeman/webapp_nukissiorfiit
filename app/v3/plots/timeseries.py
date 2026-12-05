"""Time series rows with linked x, plus an optional comparison row (v3, PLAN_v3-layout.md T4).

A thin layer over ``v2.figures``: the rows and their drawing are v2's (``figures.rows``,
``figures.data_figure``); this module adds

    rows(series, keys=None)                   -> [figures.Row], optionally only some row keys
    comparison_row(items)                     -> figures.Row of 1-2 comparison series, or None
    all_rows(rows_, comparison)               -> rows_ plus the comparison row (for row_layout)
    figure(rows_, mode, revision, ...)        -> (figure, trace keys, bin seconds)

``figure`` with no comparison series and ``band=False`` returns exactly what
``figures.data_figure`` returns. With comparison series (``api_client.Selected``, the same
kind of series as ``mode``: DailySeries for "daily", RawSeries for "raw") one more row is
appended at the bottom of the same ``make_subplots`` figure, so its x axis is matched with
the others (zoom and pan apply to every row). If the two comparison series have different
units, the second one is drawn on a right-hand y axis overlaying that row's axis.

``band=True`` (daily mode only) adds a min/max band behind each daily mean line (the
DailySeries' daily min and max). The bands go first in ``figure.data`` with a trace key of
None, so the zoom's Patch (indexed by trace key) leaves them alone.
"""
from __future__ import annotations

import plotly.graph_objects as go
from plotly.colors import hex_to_rgb, unlabel_rgb

from v2 import figures

# ---- user-visible texts (move to v3.texts when it exists) -------------------------------------
COMPARE_TITLE = "Compared with {names}"     # the comparison row's title ({names}: legend labels)
COMPARE_NAME_SEP = " / "

COMPARE_KEY = "compare"         # the comparison row's Row.key (its title annotation: "row:compare")
MAX_COMPARE = 2
BAND_ALPHA = 0.18
RIGHT_AXIS_LEGEND_X = 1.09      # the legend of a row with a right-hand axis, right of its tick labels


def rows(series: dict, keys=None) -> list:
    """``figures.rows(series)``; with ``keys`` (Row.key values, or prefixes ending in ":",
    e.g. "inclination:"), only those rows, in page order."""
    out = figures.rows(series)
    if keys is None:
        return out
    keys = list(keys)

    def wanted(row):
        return any(row.key == k or (k.endswith(":") and row.key.startswith(k)) for k in keys)
    return [row for row in out if wanted(row)]


def comparison_row(items) -> figures.Row | None:
    """The comparison row of 1-2 ``api_client.Selected`` (items without data are left out);
    None without any. More than MAX_COMPARE items is a ValueError."""
    items = list(items or [])
    if len(items) > MAX_COMPARE:
        raise ValueError(f"At most {MAX_COMPARE} comparison series, got {len(items)}")
    items = [s for s in items if len(s.series.time)]
    if not items:
        return None
    names = COMPARE_NAME_SEP.join(s.label for s in items)
    return figures.Row(COMPARE_KEY, COMPARE_TITLE.format(names=names), items[0].unit, items)


def all_rows(rows_: list, comparison=()) -> list:
    """The rows as drawn by ``figure``: ``rows_`` plus the comparison row, if any (what
    ``figures.row_layout`` needs)."""
    extra = comparison_row(comparison)
    return list(rows_) + ([extra] if extra is not None else [])


def needs_right_axis(row) -> bool:
    """Whether a comparison row's second series has another unit than its first."""
    return (row is not None and len(row.items) == 2
            and figures.unit_text(row.items[0].unit) != figures.unit_text(row.items[1].unit))


def _suffix(n: int) -> str:
    return "" if n == 1 else str(n)


def _add_right_axis(fig, row_number: int, n_axes: int, sel) -> None:
    """Moves the last trace (the comparison row's second series) to a new y axis on the
    right of row ``row_number``, overlaying that row's y axis."""
    new = n_axes + 1
    fig.data[-1].update(yaxis=f"y{new}")
    style = dict(showgrid=False, showline=True, linecolor=figures.AXIS, ticks="outside",
                 tickcolor=figures.AXIS, zeroline=False)
    fig.update_layout({
        f"yaxis{new}": dict(style, overlaying=f"y{_suffix(row_number)}", side="right",
                            anchor=f"x{_suffix(row_number)}",
                            title=dict(text=figures.unit_text(sel.unit), standoff=6)),
        f"legend{_suffix(row_number)}": dict(x=RIGHT_AXIS_LEGEND_X),
    })


def _rgba(color: str, alpha: float) -> str:
    r, g, b = hex_to_rgb(color) if color.startswith("#") else unlabel_rgb(color)
    return f"rgba({int(round(r))}, {int(round(g))}, {int(round(b))}, {alpha})"


def band_xy(d: dict) -> tuple[list, list]:
    """x, y of a closed min/max polygon per gap-free piece of ``figures.daily_trace_data``
    output (pieces separated by None, for ``fill="toself"``)."""
    xs, ys = [], []
    piece = []
    for x, lo, hi in list(zip(d["x"], d["min"], d["max"])) + [(None, None, None)]:
        if lo is None or hi is None:
            if piece:
                if xs:
                    xs.append(None)
                    ys.append(None)
                xs += [p[0] for p in piece] + [p[0] for p in reversed(piece)]
                ys += [p[2] for p in piece] + [p[1] for p in reversed(piece)]
                piece = []
            continue
        piece.append((x, lo, hi))
    return xs, ys


def _add_bands(fig, drawn_rows: list, keys: list) -> list:
    """Adds a min/max band behind every daily mean trace; returns the new trace keys."""
    by_key = {(row.key, sel.key): sel for row in drawn_rows for sel in row.items}
    n_data = len(fig.data)
    for trace in list(fig.data):
        row_key = (trace.legendgroup or "").split("|", 1)[0]
        sel = by_key.get((row_key, trace.meta))
        if sel is None:
            continue
        x, y = band_xy(figures.daily_trace_data(sel.series))
        if not x:
            continue
        fig.add_trace(go.Scatter(
            x=x, y=y, mode="lines", fill="toself", line=dict(width=0, color=trace.line.color),
            fillcolor=_rgba(trace.line.color, BAND_ALPHA), hoverinfo="skip", showlegend=False,
            legend=trace.legend, legendgroup=trace.legendgroup, xaxis=trace.xaxis, yaxis=trace.yaxis,
            connectgaps=False))
    n_bands = len(fig.data) - n_data
    if n_bands:     # the bands first (drawn below the lines); a permutation of fig.data
        fig.data = fig.data[n_data:] + fig.data[:n_data]
    return [None] * n_bands + list(keys)


def figure(rows_: list, mode: str, revision: str, comparison=(), band: bool = False,
           window=None, max_points=None, changes=None, x_range=None):
    """(figure, trace keys, bin seconds) of ``rows_`` (figures.Row) plus a comparison row of
    ``comparison`` (0-2 api_client.Selected). The other arguments are those of
    ``figures.data_figure``; ``band`` adds min/max bands in daily mode (see module doc)."""
    extra = comparison_row(comparison)
    drawn = list(rows_) + ([extra] if extra is not None else [])
    fig, keys, bin_s = figures.data_figure(drawn, mode, revision, window=window,
                                           max_points=max_points, changes=changes, x_range=x_range)
    if not drawn:
        return fig, keys, bin_s
    if needs_right_axis(extra):
        _add_right_axis(fig, len(drawn), len(drawn), extra.items[1])
    if band and mode != "raw":
        keys = _add_bands(fig, drawn, keys)
    return fig, keys, bin_s
