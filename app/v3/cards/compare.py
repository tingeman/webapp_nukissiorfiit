"""The comparison axis of the time series cards (PLAN_v3-layout.md T8, Goal 4): a searchable
multi-select "Compare with…" in the card header (gt_timeseries, generic_lines), at most 2
series of the station (``api_client.station_model``'s "series" items), drawn as one more row
at the bottom of the card's figure (same figure: linked x), with a right-hand axis for a
second unit (``v3.plots.timeseries``).

No toggle: without picks there is no comparison row and no request. The options are the
station's series recorded by the selected logger (all with "All loggers"), without the card's
own series (``own_series(item, scope)`` of the card module: a borehole card leaves out its
installation's ground temperatures, the generic card every series of its installation). With
2 picks the other options are disabled.

Design: a pick change does not refetch the tab's own data
--------------------------------------------------------
Gunicorn workers share nothing and a shared cache would be a deployment change, so the
server does not keep the tab's series between callbacks; sending them back up (the series or
the drawn figure, ~0.4-1 MB for 3 years of daily means at 10 depths, see below) on every pick
would be slow on a field connection. Instead the comparison row is an **overlay** that the
browser adds to the stored base figure:

- The card's part of the tab store (``graph_part``, built by the loader) holds the figure
  **without** the comparison row, its ``view`` with ``"base"`` (``timeseries.base_geometry``:
  row heights, trace and annotation counts, row titles; plus the loaded raw window), the
  ``"picks"`` and ``"compare"``: the overlay (``timeseries.comparison_overlay``) or None.
- The card's clientside copy callback composes the figure: the base figure with the overlay
  applied (``COMPOSE_JS``, the steps of ``timeseries.compose``), the graph height, the view
  with the comparison traces' keys, row title and items (for the Full zoom), and puts the
  picks into the picker. The overlay is used only while its ``"key"`` equals the store's (a
  late pick answer never lands on another selection's data).
- A pick change (``pick``, server): the picker's value, State the request (its comparison
  items, key, period, mode), the key store (the picks) and the card's view (the base
  geometry). It fetches only the picked series (one filtered request per pick per chunk, for
  the loaded days or raw window), builds the overlay without the base series and patches it
  into the tab store (``Patch``: nothing of the store is sent up) and the picks into the key
  store. Clearing the picks: overlay None, no request. Upload per pick change: the request
  (~5 kB with ~20 comparison items), the view (~1-2 kB) and the key store; the answer is the
  overlay (the comparison traces only).
- Controls changes (period, mode, logger) go through the loader as before: the tab's own data
  and the picks together (``data.load_comparison``). A logger change drops picks the logger
  did not record (``data.kept_picks``). A mast change makes new stores: no picks.
- Full mode: a pick change fetches the picks for the loaded raw window and resets the zoom to
  it (the base traces of the store are the loaded window's; a new uirevision), so the rows
  stay consistent; the zoom refetch then fetches the base window and the picks
  (``data.fetch_window``). Daily: the zoom is kept.

Requests per action (on top of the tab's own, see v3/cards/data.py): pick/unpick with no
picks left: none; a pick change with 1-2 picks: one filtered request per pick per chunk
(Daily: the daily chunks of the period; Full: the raw window, one chunk); controls change:
the tab's own requests plus the same per pick; Full zoom: one /raw for the tab plus one per
pick; tab switch back: none.

Ids (``card_id(card, scope, part)``): "compare" (dcc.Dropdown, multi).
"""
from __future__ import annotations

import json
import uuid

from dash import MATCH, Input, Output, Patch, State, dcc, html, no_update

from v2 import api_client, figures
from v2 import callbacks as v2_callbacks

from .. import texts
from ..plots import timeseries
from . import TabContext, card_id, data

PICKER = "compare"
MAX = timeseries.MAX_COMPARE


# ---- options --------------------------------------------------------------------------------------

def logger_series(model, logger_value) -> list:
    """The station model's series items recorded by the selected logger (all of them with All
    loggers or without a logger)."""
    items = list((model or {}).get("series") or [])
    single = isinstance(logger_value, str) and logger_value and not logger_value.startswith("all:")
    return [it for it in items if not single or logger_value in (it.get("loggers") or [])]


def available(tab: TabContext, own) -> list:
    """The comparison items of a card in a tab: the tab's series (``tab.series``, already
    limited to the logger) without the card's own (``own(item, scope)``)."""
    return [it for it in tab.series or () if not own(it, tab.scope)]


def request_items(items) -> list:
    """What the request carries of the comparison items (the loader and ``pick`` need only
    these): [{"value", "label", "fetch"}]."""
    return [{"value": it["value"], "label": it.get("label") or it["value"], "fetch": it.get("fetch") or {}}
            for it in items or [] if it.get("value")]


def picker_options(items, picks) -> list:
    """The dropdown options: every item, the unpicked ones disabled while MAX are picked."""
    picks = list(picks or [])
    full = len(picks) >= MAX
    return [{"label": it.get("label") or it["value"], "value": it["value"],
             "disabled": full and it["value"] not in picks}
            for it in items or [] if it.get("value")]


def picker(card: str, tab: TabContext, own):
    """The "Compare with…" dropdown of a card header (empty: the picks come from the tab store,
    put in by the card's copy callback)."""
    return html.Div([
        html.Span(texts.COMPARE_LABEL, className="nuki-v3-compare-label"),
        dcc.Dropdown(id=card_id(card, tab.scope, PICKER), options=picker_options(available(tab, own), []),
                     value=[], multi=True, searchable=True, clearable=True,
                     placeholder=texts.COMPARE_PLACEHOLDER, className="nuki-v3-compare"),
    ], className="nuki-v3-compare-box")


def header(card: str, tab: TabContext | None, scope: str, own):
    """The card header: its title and (in a tab) the comparison picker."""
    title = html.Div(texts.CARD_TITLES[card], className="nuki-card-title")
    if tab is None:
        tab = TabContext(scope=scope)
    return html.Div([title, picker(card, tab, own)], className="nuki-v3-card-header")


# ---- the card's part and the overlay --------------------------------------------------------------

def _iso_pair(pair):
    return [t.isoformat() for t in pair] if pair else None


def _parse_pair(pair):
    if not pair:
        return None
    lo, hi = (v2_callbacks.parse_time(t) for t in pair)
    return (lo, hi) if lo is not None and hi is not None else None


def overlay(view: dict, selected: list, items: list, picks: list, band: bool, revision: str | None = None):
    """The comparison overlay of a card (see the module docstring) for its base ``view``, or
    None (no picks with data, no base rows): ``timeseries.comparison_overlay`` plus "key" (the
    tab store key it belongs to), "picks", "items" (for the zoom) and, with ``revision``, a new
    uirevision (resets the zoom)."""
    base = (view or {}).get("base")
    if not base or not selected:
        return None
    full = view.get("mode") == "full"
    loaded = _parse_pair(base.get("loaded_range"))
    ov = timeseries.comparison_overlay(base, selected, "raw" if full else "daily", band=band,
                                       window=loaded if full else None,
                                       x_range=None if full else _parse_pair(base.get("x_range")))
    if ov is None:
        return None
    if revision:
        ov["set"].append([["layout", "uirevision"], revision])
    ov.update(key=view.get("key"), picks=list(picks), items=list(items))
    return ov


def graph_part(loaded: data.Loaded, rows_: list, no_data: str, band: bool) -> dict:
    """The tab store part of a comparison card: {"figure" (without the comparison row),
    "style", "view" (with "base"), "bin_seconds", "picks", "compare" (the overlay or None)}."""
    if not rows_:
        fig = figures.empty_figure(no_data)
        return {"figure": fig.to_plotly_json(), "style": figures.graph_style(fig), "view": None,
                "bin_seconds": None, "picks": list(loaded.picks), "compare": None}
    if loaded.figure_mode == "raw":
        fig, keys, bin_s = timeseries.figure(rows_, "raw", loaded.revision, band=band, window=loaded.shown,
                                             changes=loaded.changes)
    else:
        fig, keys, bin_s = timeseries.figure(rows_, "daily", loaded.revision, band=band, changes=loaded.changes,
                                             x_range=loaded.window)
    view = data.zoom_view(loaded, keys, rows_, fig)
    view["base"] = dict(timeseries.base_geometry(rows_, fig, keys), loaded_range=_iso_pair(loaded.shown),
                        x_range=_iso_pair(loaded.window))
    offered = data.compare_items(loaded.req.data)
    items = [offered[p] for p in loaded.picks if p in offered]
    ov = overlay(view, loaded.comparison, items, loaded.picks, band)
    if ov is not None and ov.get("bin_seconds"):
        bin_s = max(bin_s or 0, ov["bin_seconds"])
    return {"figure": fig.to_plotly_json(), "style": figures.graph_style(fig), "view": view,
            "bin_seconds": bin_s, "picks": list(loaded.picks), "compare": ov}


# ---- the browser's part ---------------------------------------------------------------------------

# timeseries.compose in JavaScript: the base figure with the overlay applied
COMPOSE_JS = """
  var compose = function (fig, ov) {
    var f = JSON.parse(JSON.stringify(fig));
    ov.set.forEach(function (op) {
      var path = op[0], node = f;
      for (var i = 0; i < path.length - 1; i++) {
        if (node[path[i]] === undefined || node[path[i]] === null) { node[path[i]] = {}; }
        node = node[path[i]];
      }
      node[path[path.length - 1]] = JSON.parse(JSON.stringify(op[1]));
    });
    f.data = (f.data || []).concat(ov.traces);
    f.layout.annotations = (f.layout.annotations || []).concat(ov.annotations);
    return f;
  };
"""


def copy_body(loading_fig, empty_fig) -> str:
    """The body of a comparison card's copy callback (``data.copy_js``): [figure, style, view,
    picker value]."""
    return (f"  var LOADING = {json.dumps(loading_fig.to_plotly_json())};\n"
            f"  var EMPTY = {json.dumps(empty_fig.to_plotly_json())};\n"
            f"  var LOADING_STYLE = {json.dumps(figures.graph_style(loading_fig))};\n"
            f"{COMPOSE_JS}"
            "  if (!part) {\n"
            "    var fig = loading ? LOADING : EMPTY;\n"
            "    return [fig, LOADING_STYLE, null, dc.no_update];\n"
            "  }\n"
            "  var picks = part.picks || [];\n"
            "  var ov = part.compare;\n"
            "  if (!ov || !part.view || JSON.stringify(ov.key) !== JSON.stringify(store.key)) {\n"
            "    return [part.figure, part.style, part.view, picks];\n"
            "  }\n"
            "  var view = Object.assign({}, part.view, {keys: part.view.keys.concat(ov.keys),\n"
            "                                           rows: part.view.rows.concat(ov.rows),\n"
            "                                           compare: ov.items});\n"
            "  return [compose(part.figure, ov), {height: ov.height + 'px'}, view, picks];")


def copy_outputs(card: str):
    return [Output(card_id(card, MATCH, "graph"), "figure"),
            Output(card_id(card, MATCH, "graph"), "style"),
            Output(card_id(card, MATCH, "view"), "data"),
            Output(card_id(card, MATCH, PICKER), "value")]


# ---- a pick change ---------------------------------------------------------------------------------

def _alert(text: str, color: str):
    return data._alert(text, color)


def pick_outputs(client, card: str, value, req: dict | None, key_state: dict | None, view: dict | None,
                 band: bool):
    """(options, tab store patch, key store patch, message, heading, info) of a pick change
    (see the module docstring)."""
    keep = (no_update,) * 5
    items = (req or {}).get("compare") or []
    picks = data.kept_picks(value, req)
    options = picker_options(items, picks)
    old = list((key_state or {}).get("picks") or [])
    if picks == old:
        return (options, *keep)
    key_patch = Patch()
    key_patch["picks"] = picks
    if not view or not view.get("base") or view.get("key") != (req or {}).get("key"):
        # the tab's data is not drawn (yet, or none): remember the picks, nothing to fetch
        return options, no_update, key_patch, no_update, no_update, no_update
    full = view.get("mode") == "full"
    offered = data.compare_items(req)
    chosen = [offered[p] for p in picks]
    selected, message = [], None
    if chosen:
        if full:
            kind, (lo, hi) = "raw", _parse_pair(view["base"].get("loaded_range"))
        else:
            kind = "daily"
            lo, hi = v2_callbacks._date(req.get("start")), v2_callbacks._date(req.get("end"))
        model = {"station": req.get("station"), "devices": req.get("devices") or []}
        try:
            selected, parts = data.fetch_comparison(client, chosen, kind, lo, hi, view.get("logger"), model)
        except api_client.ApiError as e:        # the client logged it
            return (options, no_update, no_update, _alert(texts.COMPARE_ERROR.format(reason=str(e)), "danger"),
                    no_update, no_update)
        data.logger.info("v3 compare %s %s %s: %d request(s), API %.2f s, %d bytes", view.get("scope"), card, picks,
                         sum(len(r.requests) for _, r in parts), sum(r.wall_seconds for _, r in parts),
                         sum(r.bytes for _, r in parts))
        if not selected:
            message = _alert(texts.COMPARE_NO_DATA, "info")
    ov = overlay(view, selected, chosen, picks, band, revision=uuid.uuid4().hex[:8] if full else None)
    store_patch = Patch()
    store_patch["parts"][card]["compare"] = ov
    store_patch["parts"][card]["picks"] = picks
    if full:        # the zoom goes back to the loaded window (see the module docstring)
        key_patch["window"] = (key_state or {}).get("loaded_window")
        return (options, store_patch, key_patch, message, (key_state or {}).get("heading", no_update),
                (key_state or {}).get("info", no_update))
    return options, store_patch, key_patch, message, no_update, no_update


def register(app, page, card: str, band: bool) -> None:
    """The pick callback of a comparison card (``pick_<card>``; the copy callback is the
    card's own, with ``copy_outputs``)."""

    def pick(value, req, key_state, view):
        return pick_outputs(page.client, card, value, req, key_state, view, band)

    pick.__name__ = pick.__qualname__ = f"pick_{card}"
    app.callback(
        Output(card_id(card, MATCH, PICKER), "options"),       # first: inside the tab content
        Output(data.store_id(MATCH), "data", allow_duplicate=True),
        Output(data.key_id(MATCH), "data", allow_duplicate=True),
        Output(data.status_id(MATCH, "message"), "children", allow_duplicate=True),
        Output(data.status_id(MATCH, "heading"), "children", allow_duplicate=True),
        Output(data.status_id(MATCH, "info"), "children", allow_duplicate=True),
        Input(card_id(card, MATCH, PICKER), "value"),
        State(data.request_id(MATCH), "data"),
        State(data.key_id(MATCH), "data"),
        State(card_id(card, MATCH, "view"), "data"),
        prevent_initial_call=True,
    )(pick)
