"""Time series rows with linked x, plus an optional comparison row (v3, PLAN_v3-layout_COMPLETE.md T4).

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

The comparison row's legend (shown with two series) lies inside the row, top left, in one
line (``COMPARE_LEGEND``): its labels are long ("Borehole SIS2024-03 · -0.10 m") and would be
cut off in the 150 px right margin, and with a right-hand axis a legend right of the plot
would overlap that axis' tick labels on narrow screens (a paper fraction is not a pixel
offset).

Adding the comparison row to a figure drawn before (PLAN_v3-layout_COMPLETE.md T8: a pick change must
not refetch the tab's own series, which are not kept on the server):

    base_geometry(rows_, fig, keys)            -> what the overlay needs of a base figure (JSON)
    comparison_overlay(base, comparison, ...)  -> the overlay (JSON): the comparison row alone,
                                                  plus the layout changes that make room for it
    compose(figure_dict, overlay)              -> the base figure dict with the overlay applied

``compose`` is the reference of the browser's composition (``v3.cards.compare.COMPOSE_JS``,
the same steps in JavaScript): set the ``overlay["set"]`` paths, append ``overlay["traces"]``
and ``overlay["annotations"]``. The composed figure equals ``figure(rows_, ...,
comparison=...)`` in its traces, axes, domains, titles and height.

``band=True`` (daily mode only) adds a min/max band behind each daily mean line (the
DailySeries' daily min and max). The bands go first in ``figure.data`` with a trace key of
None, so the zoom's Patch (indexed by trace key) leaves them alone.
"""
from __future__ import annotations

import copy

import plotly.graph_objects as go
from plotly.subplots import make_subplots
from plotly.colors import hex_to_rgb, unlabel_rgb

from v2 import figures

# ---- user-visible texts (move to v3.texts when it exists) -------------------------------------
COMPARE_TITLE = "Compared with {names}"     # the comparison row's title ({names}: legend labels)
COMPARE_NAME_SEP = " / "

COMPARE_KEY = "compare"         # the comparison row's Row.key (its title annotation: "row:compare")
MAX_COMPARE = 2
BAND_ALPHA = 0.18
# the comparison row's legend: inside the row, top left, one line (see the module doc); "y" is
# set to the top of the row's domain
COMPARE_LEGEND = dict(orientation="h", x=0.005, xanchor="left", yanchor="top",
                      bgcolor="rgba(255,255,255,0.75)")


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
    })


def _compare_legend(fig, row_number: int) -> None:
    name = f"legend{_suffix(row_number)}"
    top = fig.layout[f"yaxis{_suffix(row_number)}"].domain[1]
    fig.update_layout({name: dict(COMPARE_LEGEND, y=top)})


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
    if extra is not None:
        _compare_legend(fig, len(drawn))
    if needs_right_axis(extra):
        _add_right_axis(fig, len(drawn), len(drawn), extra.items[1])
    if band and mode != "raw":
        keys = _add_bands(fig, drawn, keys)
    return fig, keys, bin_s


# ---- the comparison row as an overlay of a base figure (T8) ------------------------------------

def row_px(rows_: list) -> list:
    """The plot height (px) of each row, as ``figures.data_figure`` draws them."""
    return [figures.GROUND_PX if r.tall else figures.ROW_PX for r in rows_]


def _domains(px: list) -> list:
    """[(lo, hi)] y domain of each row of a ``figures.data_figure`` with these row heights
    (the same ``make_subplots`` call, so the same arithmetic)."""
    n = len(px)
    plot_px = sum(px) + figures.GAP_PX * (n - 1)
    grid = make_subplots(rows=n, cols=1, shared_xaxes=True, row_heights=px,
                         vertical_spacing=figures.GAP_PX / plot_px if n > 1 else 0)
    return [tuple(grid.layout[f"yaxis{_suffix(r)}"].domain) for r in range(1, n + 1)]


def _height(px: list) -> int:
    return sum(px) + figures.GAP_PX * (len(px) - 1) + figures.MARGIN["t"] + figures.MARGIN["b"]


def base_geometry(rows_: list, fig, keys: list) -> dict:
    """What ``comparison_overlay`` needs of a figure drawn by ``figure(rows_, ...)`` without a
    comparison row (JSON): the row heights, the number of traces and annotations, the rows'
    title entries (``figures.row_layout``) and the trace keys."""
    return {"px": row_px(rows_), "n_traces": len(fig.data), "n_annotations": len(fig.layout.annotations),
            "rows": figures.row_layout(rows_, fig), "keys": list(keys)}


def _axis_ref(ref, n: int) -> str:
    """An axis reference of the one-row comparison figure, renumbered for row n + 1 of the
    composed figure ("x" -> "x<n+1>", "y" -> "y<n+1>", "y2" -> "y<n+2>")."""
    letter, num = ref[0], int(ref[1:] or 1)
    return f"{letter}{n + num}"


def comparison_overlay(base: dict, comparison, mode: str, band: bool = False, window=None,
                       max_points=None, x_range=None) -> dict | None:
    """The overlay that adds the comparison row of ``comparison`` (1-2 api_client.Selected)
    below the rows of a base figure (``base``: ``base_geometry``), or None without a base row
    or without comparison data. JSON:

        {"set": [[path, value], ...]  layout changes of the base figure (row domains, legend
                                      and row title positions, height, the new row's axes and
                                      legend); a path is a list of keys/indices from the figure
         "traces": [...]              the comparison row's traces (bands first in daily mode)
         "annotations": [...]         its row title
         "keys": [...]                trace keys of "traces" (None for bands), for the zoom
         "rows": [[title, keys, i]]   its title entry (figures.row_layout), i in the composed
                                      figure's annotations
         "height": px                 the composed figure's height
         "bin_seconds": ...}          the comparison row's largest bin (Full), or None
    """
    if not base or not base.get("px"):
        return None
    extra = comparison_row(comparison)
    if extra is None:
        return None
    one, keys, bin_s = figure([], mode, "", comparison=comparison, band=band, window=window,
                              max_points=max_points, x_range=x_range)
    one = one.to_plotly_json()
    lay = one["layout"]
    n = len(base["px"])
    px = list(base["px"]) + row_px([extra])
    domains = _domains(px)
    sets = []
    for r, (lo, hi) in enumerate(domains[:n], start=1):
        sets.append([["layout", f"yaxis{_suffix(r)}", "domain"], [lo, hi]])
        sets.append([["layout", f"legend{_suffix(r)}", "y"], hi])
        # as make_subplots(shared_xaxes=True): every x axis matches the bottom one
        sets.append([["layout", f"xaxis{_suffix(r)}", "matches"], f"x{n + 1}"])
    for (_title, _keys, i), (_lo, hi) in zip(base.get("rows") or [], domains):
        sets.append([["layout", "annotations", i, "y"], hi])
    lo, hi = domains[n]
    xa = dict(lay["xaxis"], anchor=f"y{n + 1}", domain=[0.0, 1.0])
    sets.append([["layout", f"xaxis{n + 1}"], xa])
    sets.append([["layout", f"yaxis{n + 1}"], dict(lay["yaxis"], anchor=f"x{n + 1}", domain=[lo, hi])])
    if "yaxis2" in lay:
        sets.append([["layout", f"yaxis{n + 2}"],
                     dict(lay["yaxis2"], anchor=f"x{n + 1}", overlaying=f"y{n + 1}")])
    sets.append([["layout", f"legend{n + 1}"], dict(lay.get("legend") or {}, y=hi)])
    height = _height(px)
    sets.append([["layout", "height"], height])
    traces = []
    for t in one["data"]:
        t = dict(t, xaxis=_axis_ref(t.get("xaxis") or "x", n), yaxis=_axis_ref(t.get("yaxis") or "y", n))
        if t.get("legend"):
            t["legend"] = f"legend{n + 1}"
        traces.append(t)
    titles = [dict(a, y=hi) for a in lay.get("annotations") or [] if a.get("name") == row_name_compare()]
    title_entry = [extra.title, [sel.key for sel in extra.items], base["n_annotations"]]
    return {"set": sets, "traces": traces, "annotations": titles, "keys": list(keys), "rows": [title_entry],
            "height": height, "bin_seconds": bin_s}


def row_name_compare() -> str:
    """The name of the comparison row's title annotation."""
    return f"row:{COMPARE_KEY}"


def compose(fig: dict, overlay: dict | None) -> dict:
    """The figure dict ``fig`` with ``overlay`` (``comparison_overlay``) applied; ``fig``
    itself when the overlay is None. The browser does the same (cards/compare.py)."""
    if not overlay:
        return fig
    out = copy.deepcopy(fig)
    for path, value in overlay["set"]:
        node = out
        for k in path[:-1]:
            if isinstance(node, dict) and node.get(k) is None:
                node[k] = {}
            node = node[k]
        node[path[-1]] = copy.deepcopy(value)
    out["data"] = list(out.get("data") or []) + copy.deepcopy(overlay["traces"])
    out["layout"]["annotations"] = list(out["layout"].get("annotations") or []) + copy.deepcopy(overlay["annotations"])
    return out
