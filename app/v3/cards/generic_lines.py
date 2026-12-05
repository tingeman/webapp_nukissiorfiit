"""The generic line card of the mast tab and of any installation kind other than borehole
(PLAN_v3-layout.md T6): every time series of the installation as basic line plots, one panel
per unit group (``v3.plots.lines.panels``: all inclination angles share one panel), linked x,
Daily means (with the min/max band) or Full resolution, the logger change markers of All
loggers, and in Full mode the refetch of the visible window on zoom or pan
(``data.register_zoom``, as the borehole time series card).

Data: the tab's loader (``v3.cards.data``, the ``"installation"`` fetcher: the installation's
series, ``installation=``, narrowed to a single logger when one is selected) calls
``store_part(loaded)`` once per load; the part (figure, graph style, zoom view) goes into the
tab's store and a clientside callback copies it into the graph (also on a revisit of the tab:
no request). No extra daily fetch in Full mode (``NEEDS_DAILY`` False).

Ids (``card_id(NAME, scope, part)``): "graph" (dcc.Graph), "view" (dcc.Store: what the zoom
needs, ``data.zoom_view``).

Hook for T8 (comparison row): as gt_timeseries, ``store_part`` passes ``loaded.comparison``
(0-2 api_client.Selected, filled by the fetcher from the tab's picks) to ``lines.figure``;
the picker itself goes into ``layout`` (the card header) in T8.
"""
from __future__ import annotations

import json

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, dcc, html

from v2 import figures
from v2 import layout as v2_layout

from .. import texts
from ..plots import lines, timeseries
from . import TabContext, card_id, data

NAME = "generic_lines"
NEEDS_DAILY = False


def _empty(message: str):
    return figures.empty_figure(message)


def layout(scope: str, tab: TabContext | None = None):
    empty = _empty(texts.CARD_LOADING)
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        dcc.Store(id=card_id(NAME, scope, "view")),
        dcc.Loading(dcc.Graph(id=card_id(NAME, scope, "graph"), config=v2_layout.CONFIG,
                              figure=empty, style=figures.graph_style(empty)),
                    type="circle", delay_show=300),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def store_part(loaded: data.Loaded) -> dict:
    """The card's part of the tab store: {"figure", "style", "view", "bin_seconds"}."""
    panels = lines.panels(loaded.series)
    comparison = list(loaded.comparison or [])
    drawn = timeseries.all_rows(panels, comparison)
    if not drawn:
        fig = _empty(texts.GENERIC_NO_DATA)
        return {"figure": fig.to_plotly_json(), "style": figures.graph_style(fig), "view": None,
                "bin_seconds": None}
    if loaded.figure_mode == "raw":
        fig, keys, bin_s = lines.figure(panels, "raw", loaded.revision, comparison=comparison,
                                        window=loaded.shown, changes=loaded.changes)
    else:
        fig, keys, bin_s = lines.figure(panels, "daily", loaded.revision, comparison=comparison,
                                        changes=loaded.changes, x_range=loaded.window)
    return {"figure": fig.to_plotly_json(), "style": figures.graph_style(fig),
            "view": data.zoom_view(loaded, keys, drawn, fig), "bin_seconds": bin_s}


def _copy_body() -> str:
    loading = _empty(texts.CARD_LOADING)
    empty = _empty("")
    return (f"  var LOADING = {json.dumps(loading.to_plotly_json())};\n"
            f"  var EMPTY = {json.dumps(empty.to_plotly_json())};\n"
            f"  var LOADING_STYLE = {json.dumps(figures.graph_style(loading))};\n"
            "  if (!part) {\n"
            "    var fig = loading ? LOADING : EMPTY;\n"
            "    return [fig, LOADING_STYLE, null];\n"
            "  }\n"
            "  return [part.figure, part.style, part.view];")


def register(app, page) -> None:
    app.clientside_callback(
        data.copy_js(NAME, _copy_body()),
        Output(card_id(NAME, MATCH, "graph"), "figure"),
        Output(card_id(NAME, MATCH, "graph"), "style"),
        Output(card_id(NAME, MATCH, "view"), "data"),
        Input(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
    )
    data.register_zoom(app, page, NAME)
