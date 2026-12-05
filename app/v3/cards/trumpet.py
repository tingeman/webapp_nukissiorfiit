"""The annual trumpet plot card of a borehole tab (PLAN_v3-layout_COMPLETE.md T5): a year picker and the
trumpet curve of that hydrological year (``v3.plots.trumpet``, ported from webapp_grl_tsp),
from the tab's daily ground temperatures: no request of its own (``NEEDS_DAILY``: in Full
mode the loader's extra /daily of the loaded range, shared with the profile card).

Years: the hydrological years (1 August to 31 July, as ``v2.trumpet`` and
``plots.trumpet.year_band``) that lie wholly within the daily data's range (Daily: the
selected period; Full: the loaded range, at most one year) and have data. Default: the last
of them that is complete in the "means" mode (``trumpet.trumpet``'s 90 % rule), else the
last. Without such a year the card says so (``texts.TRUMPET_NO_YEAR``) and draws nothing.

``store_part`` computes the trumpets once per load (``plots.trumpet.trumpets``) and puts one
figure per year into the tab store (a few KB each), so the year picker draws in the browser.

The copy runs once per load (``data.copy_js(..., once=...)``, as the profile card), so a
comparison pick does not reset the year picked.

Ids (``card_id(NAME, scope, part)``): "note", "body", "year" (dropdown), "graph", "drawn"
(dcc.Store: the load drawn).
"""
from __future__ import annotations

import datetime as dt
import json

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, dcc, html

from v2 import api_client
from v2 import layout as v2_layout

from .. import texts
from ..plots import trumpet as tr
from . import TabContext, card_id, data

NAME = "trumpet"
NEEDS_DAILY = True
YEAR_START_MONTH = 8        # as v2.trumpet.YEAR_START_MONTH


def layout(scope: str, tab: TabContext | None = None):
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        dcc.Store(id=card_id(NAME, scope, "drawn")),        # the tab store "rev" drawn
        html.Div(texts.CARD_LOADING, id=card_id(NAME, scope, "note"), className="nuki-profile-note"),
        html.Div([
            dbc.Row([
                v2_layout._field(texts.TRUMPET_YEAR, dcc.Dropdown(id=card_id(NAME, scope, "year"), options=[],
                                                                  clearable=False), xs=12, md=6, xl=4),
            ], className="g-2 mb-2"),
            dcc.Graph(id=card_id(NAME, scope, "graph"), config=v2_layout.CONFIG,
                      style={"height": f"{tr.TR_HEIGHT}px"}, figure=tr.empty_figure("")),
        ], id=card_id(NAME, scope, "body"), style={"display": "none"}),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def whole_years(years, first: dt.date, last: dt.date) -> list:
    """The hydrological years (by start year) of ``years`` that lie wholly in first..last."""
    return [y for y in years
            if dt.date(y, YEAR_START_MONTH, 1) >= first and dt.date(y + 1, YEAR_START_MONTH, 1) - dt.timedelta(days=1) <= last]


def year_label(year: int) -> str:
    return f"{year}–{year + 1}"


def store_part(loaded: data.Loaded) -> dict:
    """The card's part of the tab store: {"note"} without a year to show, else {"options",
    "default", "figures": {year: figure}, "note": None}."""
    if loaded.daily is None:
        if loaded.daily_error:
            return {"note": texts.TRUMPET_ERROR.format(reason=loaded.daily_error)}
        return {"note": texts.TRUMPET_NO_DATA}
    selected = api_client.ground_temperature(loaded.daily)
    if not any(len(s.series.time) for s in selected):
        return {"note": texts.TRUMPET_NO_DATA}
    trumpets = tr.trumpets(selected)
    first, last = loaded.daily_range
    years = whole_years(trumpets["years"], first, last)
    if not years:
        return {"note": texts.TRUMPET_NO_YEAR.format(start=first.isoformat(), end=last.isoformat())}
    complete = [y for y in years if trumpets["means"][str(y)]["complete"]]
    default = max(complete or years)
    x_range, depth_max = trumpets["x_range"]["means"], trumpets["depth_max"]
    figures = {str(y): tr.trumpet_figure(trumpets["means"][str(y)], loaded.req.scope, x_range,
                                         depth_max).to_plotly_json() for y in years}
    return {"options": [{"label": year_label(y), "value": y} for y in years], "default": default,
            "figures": figures, "note": None}


def _copy_body() -> str:
    return (f"  var LOADING = {json.dumps(texts.CARD_LOADING)};\n"
            "  if (!part) { return [[], null, loading ? LOADING : '', {display: 'none'}]; }\n"
            "  if (!part.figures) { return [[], null, part.note, {display: 'none'}]; }\n"
            "  return [part.options, part.default, part.note, {}];")


DRAW_JS = """function (year, store, req) {
  var dc = window.dash_clientside;
  var fresh = !!(store && req && JSON.stringify(store.key) === JSON.stringify(req.key));
  var part = fresh && store.parts ? store.parts[%s] : null;
  if (!part || !part.figures || year === null || year === undefined) { return dc.no_update; }
  return part.figures[String(year)] || dc.no_update;
}""" % json.dumps(NAME)


def register(app, page) -> None:
    app.clientside_callback(
        data.copy_js(NAME, _copy_body(), once=4),       # once per load: a pick keeps the setting
        Output(card_id(NAME, MATCH, "year"), "options"),
        Output(card_id(NAME, MATCH, "year"), "value"),
        Output(card_id(NAME, MATCH, "note"), "children"),
        Output(card_id(NAME, MATCH, "body"), "style"),
        Output(card_id(NAME, MATCH, "drawn"), "data"),
        Input(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        State(card_id(NAME, MATCH, "drawn"), "data"),
    )
    app.clientside_callback(
        DRAW_JS,
        Output(card_id(NAME, MATCH, "graph"), "figure"),
        Input(card_id(NAME, MATCH, "year"), "value"),
        State(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        prevent_initial_call=True,
    )
