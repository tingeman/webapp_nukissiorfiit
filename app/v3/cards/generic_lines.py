"""The generic line card of the mast tab and of any installation kind other than borehole
(PLAN_v3-layout_COMPLETE.md T6): every time series of the installation as basic line plots, one panel
per unit group (``v3.plots.lines.panels``: all inclination angles share one panel), linked x,
Daily means (with the min/max band) or Full resolution, the logger change markers of All
loggers, and in Full mode the refetch of the visible window on zoom or pan
(``data.register_zoom``, as the borehole time series card).

Data: the tab's loader (``v3.cards.data``, the ``"installation"`` fetcher: the installation's
series: /daily with ``installation=``, /raw per logger without it, see there) calls
``store_part(loaded)`` once per load; the part (figure, graph style, zoom view) goes into the
tab's store and a clientside callback copies it into the graph (also on a revisit of the tab:
no request). No extra daily fetch in Full mode (``NEEDS_DAILY`` False).

Ids (``card_id(NAME, scope, part)``): "graph" (dcc.Graph), "view" (dcc.Store: what the zoom
needs, ``data.zoom_view``).

Comparison (T8, ``v3.cards.compare``): as gt_timeseries; the picker leaves out every series
of this installation (``own_series``). Ids: also "compare" (the picker).
"""
from __future__ import annotations

import dash_bootstrap_components as dbc
from dash import MATCH, Input, State, dcc

from v2 import figures
from v2 import layout as v2_layout

from .. import texts
from ..plots import lines
from . import TabContext, card_id, compare, data

NAME = "generic_lines"
NEEDS_DAILY = False
BAND = True                 # the min/max band in Daily (lines.figure's default)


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
    """Every series of this installation (shown by the card itself, not offered to compare)."""
    return item.get("scope") == f"installation:{scope}"


def store_part(loaded: data.Loaded) -> dict:
    """The card's part of the tab store (``compare.graph_part``, panels as ``lines.figure``
    draws them, with the min/max band in Daily): {"figure" (without the comparison row),
    "style", "view", "bin_seconds", "picks", "compare"}."""
    return compare.graph_part(loaded, lines.panels(loaded.series), texts.GENERIC_NO_DATA, BAND)


def _copy_body() -> str:
    return compare.copy_body(_empty(texts.CARD_LOADING), _empty(""))


def register(app, page) -> None:
    app.clientside_callback(
        data.copy_js(NAME, _copy_body()),
        *compare.copy_outputs(NAME),
        Input(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
    )
    compare.register(app, page, NAME, BAND)
    data.register_zoom(app, page, NAME)
