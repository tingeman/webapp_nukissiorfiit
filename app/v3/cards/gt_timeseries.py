"""The ground temperature time series card of a borehole tab (PLAN_v3-layout_COMPLETE.md T5): v2's
ground temperature row for this installation (``v3.plots.timeseries``, rows filtered to
"ground"), Daily means or Full resolution, the logger (and borehole) change markers of All
loggers, and in Full mode the refetch of the visible window on zoom or pan
(``data.register_zoom``, as v2).

Data: the tab's loader (``v3.cards.data``) calls ``store_part(loaded)`` once per load; the
part (figure, graph style, zoom view) goes into the tab's store and a clientside callback
copies it into the graph (also on a revisit of the tab: no request). The zoom patches the
graph and the card's view store.

Ids (``card_id(NAME, scope, part)``): "graph" (dcc.Graph), "view" (dcc.Store: what the zoom
needs, ``data.zoom_view``).

The marks: the profile's day marker and the trumpet's year band (PLAN_v3-trumpet.md T3)
-------------------------------------------------------------------------------------
One clientside callback (``MARKS_JS``, Python reference ``marks``; no request) draws both on
the graph, so that this card expects the gt_profile and trumpet cards in the same tab (a
borehole tab has all three). Inputs: the card's "view" store (the copy sets it with every
figure it draws: a load, a revisit, a Daily/Full or period change (new content), a
comparison pick (re-composition); the Full zoom patches it after a refetch), the trumpet's
year slider (None while the trumpet shows no year: no band), the profile's day slider and
profile store (the marker: ``gt_profile.MARKER_FN``); State the graph's figure. It patches
``layout.shapes`` and ``layout.annotations`` whole, as the current ones with its own items
(found by name: ``gt_profile.MARKER_NAME``, ``trumpet.BAND_NAME``, ``BAND_LABEL_NAME``)
replaced; everything else stays (the logger change lines and labels, the row titles, the
comparison row's title), in its place: the band label is appended last, so the annotation
indices the zoom patches (the row titles, ``view["rows"]``) do not move. Nothing changed:
no_update. One writer for both, because two callbacks that each rewrite the list from the
same figure, run in the same pass (a load sets the view and the profile store together),
would each drop the other's item.

Order: the band first (drawn below the marker), then the marker, then the figure's own
shapes. The band spans the ground temperature rows only (``rows_bottom``: from the bottom of
the base figure's last row, so not the comparison row, to the top) and is clipped to the x
extent of the figure's data (``x_extent``), so an autoranged x axis does not widen to it
(``v3.plots.trumpet.time_band``); the x range itself is never changed. The day marker spans
the whole figure, as in v2.

Comparison (T8, ``v3.cards.compare``): the "Compare with…" picker in the card header offers
the station's series without this borehole's ground temperatures (``own_series``); picks add
a row at the bottom of the figure, drawn in the browser as an overlay of the stored figure,
so a pick change fetches only the picked series. Ids: also "compare" (the picker).
"""
from __future__ import annotations

import json

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, dcc

from v2 import figures
from v2 import layout as v2_layout

from .. import texts
from ..plots import timeseries
from ..plots import trumpet as tr
from . import TabContext, card_id, compare, data, gt_profile, trumpet

NAME = "gt_timeseries"
ROWS = ["ground"]           # the rows of figures.rows this card shows
BAND = False                # v2's look: no min/max band


def _empty(message: str):
    return figures.empty_figure(message)


def layout(scope: str, tab: TabContext | None = None):
    empty = _empty(texts.CARD_LOADING)
    return dbc.Card(dbc.CardBody([
        compare.header(NAME, tab, scope, own_series),
        dcc.Store(id=card_id(NAME, scope, "view")),
        dcc.Loading(dcc.Graph(id=card_id(NAME, scope, "graph"), config=v2_layout.CONFIG,
                              figure=empty, style=figures.graph_style(empty)),
                    type="circle", delay_show=300),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def own_series(item: dict, scope: str) -> bool:
    """This borehole's ground temperatures (shown by the card itself, not offered to compare)."""
    return (item.get("scope") == f"installation:{scope}"
            and (item.get("fetch") or {}).get("timeseries_name") == "GroundTemperature")


def store_part(loaded: data.Loaded) -> dict:
    """The card's part of the tab store (``compare.graph_part``): {"figure" (without the
    comparison row), "style", "view", "bin_seconds", "picks", "compare"}."""
    return compare.graph_part(loaded, timeseries.rows(loaded.series, keys=ROWS), texts.GT_NO_DATA, BAND)


def _copy_body() -> str:
    return compare.copy_body(_empty(texts.CARD_LOADING), _empty(""))


# ---- the marks (see the module docstring) ---------------------------------------------------

def _ends(xs) -> list:
    """The first and the last x of a trace that are not None."""
    first = next((v for v in xs if v is not None), None)
    last = next((v for v in reversed(xs) if v is not None), None)
    return [v for v in (first, last) if v is not None]


def x_extent(fig: dict) -> tuple:
    """(lo, hi) of the figure's data x ("YYYY-MM-DD HH:MM:SS", ``tr.time_text``), from each
    trace's first and last x (the traces are in time order); (None, None) without any."""
    lo = hi = None
    for t in fig.get("data") or []:
        xs = t.get("x")
        if not isinstance(xs, (list, tuple)):
            continue
        for v in _ends(xs):
            s = tr.time_text(v)
            lo = s if lo is None or s < lo else lo
            hi = s if hi is None or s > hi else hi
    return lo, hi


def rows_bottom(fig: dict, view: dict) -> float:
    """The bottom (paper) of the ground temperature rows: of the base figure's last row
    (``view["base"]["px"]``), whose domain the comparison row's overlay moves up."""
    n = len(((view or {}).get("base") or {}).get("px") or [])
    axis = (fig.get("layout") or {}).get("yaxis" + ("" if n <= 1 else str(n))) or {}
    domain = axis.get("domain")
    return float(domain[0]) if domain else 0.0


def marks(fig, view, day, profile_store, year) -> dict | None:
    """What ``MARKS_JS`` assigns (its Python reference): {"shapes"?: [...], "annotations"?:
    [...]} of the graph's ``fig`` (a figure dict) with the day marker of ``day`` and the
    profile store, and the band of the trumpet ``year`` (None: none), each replaced by
    name; only the lists that change; None: nothing to change, or no data drawn (no
    ``view`` with a base: loading, no rows)."""
    if not fig or not view or not view.get("base"):
        return None
    layout = fig.get("layout") or {}
    old_shapes, old_annotations = list(layout.get("shapes") or []), list(layout.get("annotations") or [])
    shapes = [s for s in old_shapes if s.get("name") not in (gt_profile.MARKER_NAME, tr.BAND_NAME)]
    annotations = [a for a in old_annotations if a.get("name") != tr.BAND_LABEL_NAME]
    marker = gt_profile.day_marker(day, profile_store)
    if marker is not None:
        shapes.insert(0, marker)
    band = tr.time_band(year, *x_extent(fig), rows_bottom(fig, view))
    if band is not None:
        shapes.insert(0, band[0])
        annotations.append(band[1])
    out = {}
    if shapes != old_shapes:
        out["shapes"] = shapes
    if annotations != old_annotations:
        out["annotations"] = annotations
    return out or None


MARKS_FN = """function tsMarks(fig, view, day, pstore, year) {
  if (!fig || !view || !view.base) { return null; }
  var lay = fig.layout || {};
  var oldShapes = lay.shapes || [], oldAnnotations = lay.annotations || [];
  var shapes = oldShapes.filter(function (s) { return s.name !== %(marker)s && s.name !== %(band)s; });
  var annotations = oldAnnotations.filter(function (a) { return a.name !== %(label)s; });
  var marker = (%(marker_fn)s)(day, pstore);
  if (marker) { shapes.unshift(marker); }
  var text = function (v) {
    var s = String(v).replace("T", " ");
    if (s.length === 10) { s += " 00:00:00"; }
    return s.slice(0, 19);
  };
  var lo = null, hi = null;
  var take = function (v) {
    var s = text(v);
    if (lo === null || s < lo) { lo = s; }
    if (hi === null || s > hi) { hi = s; }
  };
  (fig.data || []).forEach(function (t) {
    var xs = t && t.x;
    if (!Array.isArray(xs)) { return; }
    var i, j;
    for (i = 0; i < xs.length; i++) { if (xs[i] !== null && xs[i] !== undefined) { take(xs[i]); break; } }
    for (j = xs.length - 1; j >= 0; j--) { if (xs[j] !== null && xs[j] !== undefined) { take(xs[j]); break; } }
  });
  var n = (view.base.px || []).length;
  var axis = lay["yaxis" + (n <= 1 ? "" : n)] || {};
  var y0 = axis.domain ? Number(axis.domain[0]) : 0;
  var band = (%(band_fn)s)(year, lo, hi, y0);
  if (band) { shapes.unshift(band[0]); annotations.push(band[1]); }
  var out = {}, changed = false;
  if (JSON.stringify(shapes) !== JSON.stringify(oldShapes)) { out.shapes = shapes; changed = true; }
  if (JSON.stringify(annotations) !== JSON.stringify(oldAnnotations)) { out.annotations = annotations; changed = true; }
  return changed ? out : null;
}""" % {"marker": json.dumps(gt_profile.MARKER_NAME), "band": json.dumps(tr.BAND_NAME),
        "label": json.dumps(tr.BAND_LABEL_NAME), "marker_fn": gt_profile.MARKER_FN, "band_fn": trumpet.BAND_FN}

MARKS_JS = ("function (view, year, day, pstore, fig) {\n"
            "  var dc = window.dash_clientside;\n"
            "  var out = (" + MARKS_FN + ")(fig, view, day, pstore, year);\n"
            "  if (!out) { return dc.no_update; }\n"
            "  var patch = new dc.Patch();\n"
            "  if (out.shapes) { patch.assign([\"layout\", \"shapes\"], out.shapes); }\n"
            "  if (out.annotations) { patch.assign([\"layout\", \"annotations\"], out.annotations); }\n"
            "  return patch.build();\n"
            "}")


def register(app, page) -> None:
    app.clientside_callback(
        data.copy_js(NAME, _copy_body()),
        *compare.copy_outputs(NAME),
        Input(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
    )
    app.clientside_callback(
        MARKS_JS,               # the day marker and the year band (module docstring)
        Output(card_id(NAME, MATCH, "graph"), "figure", allow_duplicate=True),
        Input(card_id(NAME, MATCH, "view"), "data"),
        Input(card_id(trumpet.NAME, MATCH, "year"), "value"),
        Input(card_id(gt_profile.NAME, MATCH, "day"), "value"),
        Input(card_id(gt_profile.NAME, MATCH, "store"), "data"),
        State(card_id(NAME, MATCH, "graph"), "figure"),
        prevent_initial_call=True,
    )
    compare.register(app, page, NAME, BAND)
    data.register_zoom(app, page, NAME)
