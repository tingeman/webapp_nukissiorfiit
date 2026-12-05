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
day's profile and patches the time series card's shapes (the day marker plus the logger
change lines), so this card expects the gt_timeseries card in the same tab.

The copy runs once per load (``data.copy_js(..., once=...)``: the tab store's "rev" drawn is
kept in the card's "drawn" store), so a comparison pick, which patches the tab store, does
not move the slider back to the last day.

Ids (``card_id(NAME, scope, part)``): "note", "body", "day" (slider), "envelope", "label",
"graph", "store" (dcc.Store: the profile store), "drawn" (dcc.Store: the load drawn).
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
from ..plots import profile
from . import TabContext, card_id, data, gt_timeseries

NAME = "gt_profile"
NEEDS_DAILY = True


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
                      style={"height": f"{figures.PROFILE_HEIGHT}px"},
                      figure=figures.empty_figure("", figures.PROFILE_HEIGHT)),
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


DRAW_JS = """function (day, envelope, store) {
  var dc = window.dash_clientside;
  if (!store || !dc.nuki || !dc.nuki.profile) { return [dc.no_update, dc.no_update, dc.no_update]; }
  return dc.nuki.profile(day, envelope, store);
}"""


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
    # v2's drawing (assets/profile.js): the profile of the day, its label, the day marker on
    # the time series card
    app.clientside_callback(
        DRAW_JS,
        Output(card_id(NAME, MATCH, "graph"), "figure"),
        Output(card_id(NAME, MATCH, "label"), "children"),
        Output(card_id(gt_timeseries.NAME, MATCH, "graph"), "figure", allow_duplicate=True),
        Input(card_id(NAME, MATCH, "day"), "value"),
        Input(card_id(NAME, MATCH, "envelope"), "value"),
        Input(card_id(NAME, MATCH, "store"), "data"),
        prevent_initial_call=True,
    )
