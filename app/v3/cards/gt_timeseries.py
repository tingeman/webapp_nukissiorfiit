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
needs, ``data.zoom_view``). The profile card (gt_profile) patches the graph's shapes (the
day marker), so it expects this card in the same tab.

Comparison (T8, ``v3.cards.compare``): the "Compare with…" picker in the card header offers
the station's series without this borehole's ground temperatures (``own_series``); picks add
a row at the bottom of the figure, drawn in the browser as an overlay of the stored figure,
so a pick change fetches only the picked series. Ids: also "compare" (the picker).
"""
from __future__ import annotations

import dash_bootstrap_components as dbc
from dash import MATCH, Input, State, dcc

from v2 import figures
from v2 import layout as v2_layout

from .. import texts
from ..plots import timeseries
from . import TabContext, card_id, compare, data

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


def register(app, page) -> None:
    app.clientside_callback(
        data.copy_js(NAME, _copy_body()),
        *compare.copy_outputs(NAME),
        Input(data.store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
    )
    compare.register(app, page, NAME, BAND)
    data.register_zoom(app, page, NAME)
