"""The ground temperature profile card of a borehole tab (PLAN_v3-layout_COMPLETE.md T5): v2's profile
card (day slider, envelope choice, drawn in the browser), from the tab's daily data
(``v3.plots.profile``).

Data: ``store_part(loaded)`` makes the profile store (v2.profile.store_data plus the drawing
template, ``v3.plots.profile.store``) and the slider setup (v2's ``profile_setup`` as plain
data) from ``loaded.daily``: the load's /daily in Daily mode; in Full mode the extra /daily of
the loaded range, which the loader fetches because this card says ``NEEDS_DAILY`` (as v2
does for its profile: one /daily request set for the days of the raw range, after the raw
one; its failure is shown in this card only).

Drawing (no request, not even to this server): a clientside callback copies the part from
the tab store into the slider, the note and the card's profile store; v2's clientside
function ``dash_clientside.nuki.profile`` (app/v2/assets/profile.js, linked by
``v3.create_app``; it also defines the slider tooltip's ``dccFunctions.nukiDay``) draws the
day's profile and its label. Its third result, v2's patch of the time series' shapes (the
day marker plus the logger change lines), is not used here (PLAN_v3-trumpet.md T3): the time
series card draws the day marker itself, with the trumpet's year band, in one callback
(``gt_timeseries.MARKS_JS``, Inputs this card's "day" slider and "store"), so the two never
overwrite each other. ``MARKER_FN`` is the marker as profile.js places it (the store's
``draw.marker`` over the day, clamped to the store's days as profile.js), named
``MARKER_NAME``; ``day_marker`` is its Python reference.

The copy runs once per load (``data.copy_js(..., once=...)``: the tab store's "rev" drawn is
kept in the card's "drawn" store), so a comparison pick, which patches the tab store, does
not move the slider back to the last day.

Size (PLAN_v3-trumpet.md T2): the plot is ``v3.plots.profile.PROFILE_HEIGHT`` (600 px) tall
and at most ``v3.plots.SQUARE_MAX_WIDTH`` wide (``square_style``), left-aligned; the tab
places this card next to the trumpet on wide windows (``v3.tabs.ROWS``).

"Show values" (``values.fold``, closed): the day shown per depth (depth, mean, min, max), plus
the annual min and max while the envelope choice shows the annual envelope ("annual",
"both": the drawing template's ``envelopes``, as profile.js decides), from the same profile
store, filled by the drawing callback (``DRAW_JS``: ``VALUES_FN`` after v2's drawing; no
request). Depths without any value shown that day are left out. ``value_table`` is its
Python reference.

Ids (``card_id(NAME, scope, part)``): "note", "body", "day" (slider), "envelope", "label",
"graph", "table" (the fold's content), "store" (dcc.Store: the profile store), "drawn"
(dcc.Store: the load drawn).
"""
from __future__ import annotations

import json

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, dcc, html

from v2 import api_client, figures
from v2 import layout as v2_layout
from v2 import profile as v2_profile
from v2 import texts as v2_texts

from .. import texts
from ..plots import profile, square_style
from . import TabContext, card_id, data, values

NAME = "gt_profile"
NEEDS_DAILY = True
MARKER_NAME = "profile-day"         # the day marker's shape in the time series (gt_timeseries.marks)


def layout(scope: str, tab: TabContext | None = None):
    envelope = dbc.RadioItems(
        id=card_id(NAME, scope, "envelope"), value="day", persistence=True, persistence_type="session",
        options=[{"label": v2_texts.ENV_DAY, "value": "day"},
                 {"label": v2_texts.ENV_ANNUAL, "value": "annual"},
                 {"label": v2_texts.ENV_BOTH, "value": "both"}],
        className="btn-group", inputClassName="btn-check",
        labelClassName="btn btn-outline-primary btn-sm", labelCheckedClassName="active")
    slider = dcc.Slider(
        id=card_id(NAME, scope, "day"), min=0, max=1, step=1, value=None, marks={}, included=False,
        allow_direct_input=False, updatemode="drag",
        tooltip={"placement": "bottom", "always_visible": True, "transform": "nukiDay"})
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        dcc.Store(id=card_id(NAME, scope, "store")),
        dcc.Store(id=card_id(NAME, scope, "drawn")),        # the tab store "rev" drawn
        html.Div(texts.CARD_LOADING, id=card_id(NAME, scope, "note"), className="nuki-profile-note"),
        html.Div([
            dbc.Row([
                v2_layout._field(v2_texts.PROFILE_DAY, html.Div(slider, className="nuki-profile-slider"), xs=12),
                v2_layout._field(v2_texts.PROFILE_ENVELOPE, html.Div(envelope, title=v2_texts.ENVELOPE_HELP), xs=12),
            ], className="g-2 mb-2"),
            html.Div(id=card_id(NAME, scope, "label"), className="nuki-info"),
            # explicit height: created inside the hidden body (see v2.layout.profile_section)
            dcc.Graph(id=card_id(NAME, scope, "graph"), config=v2_layout.CONFIG,
                      style=square_style(profile.PROFILE_HEIGHT),
                      figure=figures.empty_figure("", profile.PROFILE_HEIGHT)),
            values.fold(card_id(NAME, scope, "table")),
        ], id=card_id(NAME, scope, "body"), style={"display": "none"}),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def setup(store) -> dict:
    """v2.callbacks.profile_setup as plain data: {"min", "max", "marks", "value", "hidden",
    "note"} (the note a text: v2 shows the error as an alert, here as the note)."""
    hidden = {"min": 0, "max": 1, "marks": {}, "value": None, "hidden": True}
    if not store:
        return dict(hidden, note=v2_texts.PROFILE_EMPTY)
    if store.get("error"):
        return dict(hidden, note=v2_texts.PROFILE_ERROR.format(reason=store["error"]))
    if not profile.has_profile(store):
        return dict(hidden, note=texts.PROFILE_NO_GROUND)
    first, last = store["first"], profile.last_day(store)
    marks = {str(k): v for k, v in profile.slider_marks(first, last).items()}
    return {"min": first, "max": last, "marks": marks, "value": last, "hidden": False, "note": None}


def store_part(loaded: data.Loaded) -> dict:
    """The card's part of the tab store: {"store": the profile store, "setup": setup()}."""
    req = loaded.req
    scope = [req.scope, req.logger_value]
    if loaded.daily is None:
        store = v2_profile.empty(scope, loaded.daily_error)
    else:
        source = v2_texts.HEADING_SEP.join([req.label, data.who(req, loaded.loggers if req.logger is None else None)])
        store = profile.store(api_client.ground_temperature(loaded.daily), scope, revision=loaded.revision,
                              changes=loaded.changes, source=source)
    return {"store": store, "setup": setup(store)}


def _copy_body() -> str:
    return (f"  var LOADING = {json.dumps(texts.CARD_LOADING)};\n"
            "  var s = part ? part.setup : null;\n"
            "  if (!s) {\n"
            "    return [0, 1, {}, null, {display: 'none'}, loading ? LOADING : '', null];\n"
            "  }\n"
            "  return [s.min, s.max, s.marks, s.value, s.hidden ? {display: 'none'} : {}, s.note,\n"
            "          s.hidden ? null : part.store];")


# ---- "Show values" (the fold under the plot) -------------------------------------------------

TABLE_HEAD = [texts.PROFILE_TABLE_DEPTH, texts.PROFILE_TABLE_MEAN, texts.PROFILE_TABLE_MIN, texts.PROFILE_TABLE_MAX]
TABLE_HEAD_ANNUAL = TABLE_HEAD + [texts.PROFILE_TABLE_ANNUAL_MIN, texts.PROFILE_TABLE_ANNUAL_MAX]


def _value(v) -> str:
    return "" if v is None else f"{v:.2f}"


def value_table(day, envelope, store) -> tuple | None:
    """(title, head, rows) of the fold for the slider's ``day`` (days since 1970-01-01; None:
    the last day; clamped to the store's days, as profile.js) and the ``envelope`` choice; None
    without a profile. ``VALUES_FN``'s Python reference."""
    if not store or not store.get("keys") or not store.get("draw"):
        return None
    first, last = store["first"], store["first"] + store["n"] - 1
    d = last if day is None else min(max(round(float(day)), first), last)
    i = d - first
    envelopes = store["draw"]["envelopes"]
    annual = "annual-max" in (envelopes.get(envelope) or envelopes["day"])
    names = ("mean", "min", "max") + (("amin", "amax") if annual else ())
    rows = []
    for r, depth in enumerate(store["depths"]):
        vals = [store[name][r][i] for name in names]
        if all(v is None for v in vals):
            continue
        rows.append([f"{depth:g}"] + [_value(v) for v in vals])
    title = texts.PROFILE_TABLE_TITLE.format(day=v2_profile.day_text(d))
    return title, list(TABLE_HEAD_ANNUAL if annual else TABLE_HEAD), rows


VALUES_FN = """function profileValues(dayValue, envelope, store) {
  if (!store || !store.keys || !store.keys.length || !store.draw) { return null; }
  var last = store.first + store.n - 1;
  var day = (dayValue === null || dayValue === undefined || isNaN(dayValue)) ? last : Math.round(Number(dayValue));
  day = Math.min(Math.max(day, store.first), last);
  var i = day - store.first;
  var kinds = store.draw.envelopes[envelope] || store.draw.envelopes.day;
  var annual = kinds.indexOf("annual-max") >= 0;
  var names = annual ? ["mean", "min", "max", "amin", "amax"] : ["mean", "min", "max"];
  var text = function (v) { return (v === null || v === undefined) ? "" : Number(v).toFixed(2); };
  var rows = [];
  for (var r = 0; r < store.depths.length; r++) {
    var vals = names.map(function (n) { return store[n][r][i]; });
    if (vals.every(function (v) { return v === null || v === undefined; })) { continue; }
    rows.push([String(Number(store.depths[r]))].concat(vals.map(text)));
  }
  var iso = new Date(day * 86400000).toISOString().slice(0, 10);
  var title = %(title)s.replace("{day}", iso);
  return valuesTable(title, annual ? %(head_annual)s : %(head)s, rows, %(empty)s);
}""" % {"title": json.dumps(texts.PROFILE_TABLE_TITLE), "head": json.dumps(TABLE_HEAD),
        "head_annual": json.dumps(TABLE_HEAD_ANNUAL), "empty": json.dumps(texts.PROFILE_TABLE_EMPTY)}

DRAW_JS = ("function (day, envelope, store) {\n"
           "  var dc = window.dash_clientside;\n"
           "  if (!store || !dc.nuki || !dc.nuki.profile) {\n"
           "    return [dc.no_update, dc.no_update, dc.no_update];\n"
           "  }\n"
           "  var out = dc.nuki.profile(day, envelope, store);     // [figure, label, (unused) shapes]\n"
           "  var table = (" + VALUES_FN + ")(day, envelope, store);\n"
           "  return [out[0], out[1], table === null ? dc.no_update : table];\n"
           "}").replace("valuesTable(", "(" + values.TABLE_FN + ")(")


# ---- the day marker in the time series (drawn by gt_timeseries.MARKS_JS) ----------------------

def day_marker(day, store) -> dict | None:
    """The day marker of the slider's ``day`` (None: the last day; clamped to the store's
    days, as profile.js) on the time series: the store's ``draw.marker`` over that UTC day,
    named MARKER_NAME; None without a profile. ``MARKER_FN``'s Python reference."""
    if not store or not store.get("keys") or not store.get("draw"):
        return None
    first, last = store["first"], store["first"] + store["n"] - 1
    d = last if day is None else min(max(round(float(day)), first), last)
    return dict(store["draw"]["marker"], x0=f"{v2_profile.day_text(d)} 00:00:00",
                x1=f"{v2_profile.day_text(d + 1)} 00:00:00", name=MARKER_NAME)


MARKER_FN = """function profileMarker(dayValue, store) {
  if (!store || !store.keys || !store.keys.length || !store.draw) { return null; }
  var last = store.first + store.n - 1;
  var day = (dayValue === null || dayValue === undefined || isNaN(dayValue)) ? last : Math.round(Number(dayValue));
  day = Math.min(Math.max(day, store.first), last);
  var iso = function (d) { return new Date(d * 86400000).toISOString().slice(0, 10); };
  return Object.assign({}, store.draw.marker, {x0: iso(day) + " 00:00:00", x1: iso(day + 1) + " 00:00:00",
                                               name: %s});
}""" % json.dumps(MARKER_NAME)


def register(app, page) -> None:
    app.clientside_callback(
        data.copy_js(NAME, _copy_body(), once=7),       # once per load: a pick keeps the setting
        Output(card_id(NAME, MATCH, "day"), "min"),
        Output(card_id(NAME, MATCH, "day"), "max"),
        Output(card_id(NAME, MATCH, "day"), "marks"),
        Output(card_id(NAME, MATCH, "day"), "value"),
        Output(card_id(NAME, MATCH, "body"), "style"),
        Output(card_id(NAME, MATCH, "note"), "children"),
        Output(card_id(NAME, MATCH, "store"), "data"),
        Output(card_id(NAME, MATCH, "drawn"), "data"),
        Input(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        State(card_id(NAME, MATCH, "drawn"), "data"),
    )
    # v2's drawing (assets/profile.js): the profile of the day and its label (the day marker
    # on the time series: gt_timeseries.MARKS_JS); then the values of the day ("Show values")
    app.clientside_callback(
        DRAW_JS,
        Output(card_id(NAME, MATCH, "graph"), "figure"),
        Output(card_id(NAME, MATCH, "label"), "children"),
        Output(card_id(NAME, MATCH, "table"), "children"),
        Input(card_id(NAME, MATCH, "day"), "value"),
        Input(card_id(NAME, MATCH, "envelope"), "value"),
        Input(card_id(NAME, MATCH, "store"), "data"),
        prevent_initial_call=True,
    )
