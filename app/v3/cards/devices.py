"""The Recording devices card (PLAN_v3-layout_COMPLETE.md T7), the card of the Recording devices tab
(``tabs.DEVICES``): a device picker, then generic line panels (``v3.plots.lines``) of that
device's device sensors (the sensors without an installation, whatever their role: its
battery, ...; ``api_client.station_model``). Daily means or Full resolution, and in Full mode
the refetch of the visible window on zoom or pan (``data.register_zoom``).

Data: the tab's fetcher ``"devices"`` (``data.fetch_devices``): one filtered request per
chunk (``station`` + the device's serial/deveui + ``sensor_name__in`` of its device sensors),
never the whole device. The picked device is the request's ``extra`` (``data.device_extra``)
and the sixth element of its key, so:

- opening the tab: the default device (``data.default_device``: the selected single logger,
  else the station's device with the latest measurement), one load;
- picking another device: ``pick`` puts it into the request (``data.with_extra``), which
  triggers one load (no request when the tab's key store holds that device and controls);
- back to the tab with the same controls and device: no request; after a pick, the picker
  puts the picked device back (``data.remembered_device``), so a revisit makes no request
  either while the logger stays (a new period or Daily/Full: one load of that device);
- a device without device sensors: a note, no request.

The tab store keeps one load, so going back to a device picked before (A, B, A) loads A again.

Ids (``card_id(NAME, scope, part)``): "device" (dcc.Dropdown), "graph" (dcc.Graph), "view"
(dcc.Store: what the zoom needs, ``data.zoom_view``).
"""
from __future__ import annotations

import json

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, dcc, html, no_update

from v2 import figures
from v2 import layout as v2_layout

from .. import texts
from ..plots import lines
from . import TabContext, card_id, data

NAME = "devices"


def _empty(message: str):
    return figures.empty_figure(message)


def layout(scope: str, tab: TabContext | None = None):
    empty = _empty(texts.CARD_LOADING)
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        dbc.Label(texts.DEVICES_PICK, className="nuki-label"),
        dcc.Dropdown(id=card_id(NAME, scope, "device"), options=[], value=None, clearable=False,
                     searchable=False, className="nuki-v3-device-picker mb-2"),
        dcc.Store(id=card_id(NAME, scope, "view")),
        dcc.Loading(dcc.Graph(id=card_id(NAME, scope, "graph"), config=v2_layout.CONFIG,
                              figure=empty, style=figures.graph_style(empty)),
                    type="circle", delay_show=300),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def options(req: dict | None) -> list:
    """The picker's options: the station's devices of the request (by first measurement)."""
    return [{"label": d.get("label") or d.get("value"), "value": d["value"]}
            for d in (req or {}).get("devices") or [] if d.get("value")]


def pick(req: dict | None, value, model, key_state):
    """(options, value, request) of the picker (see the module docstring): the request's
    device into the picker, or the picked device into the request; the remembered device
    (a revisit after a pick) back into both."""
    if not req:
        return [], None, no_update
    extra = req.get("extra") if isinstance(req.get("extra"), dict) else {}
    current = extra.get("device")
    if value is None or value == current:
        remembered = data.remembered_device(req, key_state) if value is None else None
        if remembered:
            return options(req), remembered, data.with_extra(req, data.device_extra(model, remembered))
        return options(req), current, no_update
    return no_update, no_update, data.with_extra(req, data.device_extra(model, value))


def store_part(loaded: data.Loaded) -> dict:
    """The card's part of the tab store: {"figure", "style", "view", "bin_seconds"}."""
    panels = lines.panels(loaded.series)
    if not panels:
        fig = _empty(texts.DEVICE_NO_SERIES)
        return {"figure": fig.to_plotly_json(), "style": figures.graph_style(fig), "view": None,
                "bin_seconds": None}
    if loaded.figure_mode == "raw":
        fig, keys, bin_s = lines.figure(panels, "raw", loaded.revision, window=loaded.shown,
                                        changes=loaded.changes, x_range=loaded.axis)
    else:
        fig, keys, bin_s = lines.figure(panels, "daily", loaded.revision, changes=loaded.changes,
                                        x_range=loaded.window)
    return {"figure": fig.to_plotly_json(), "style": figures.graph_style(fig),
            "view": data.zoom_view(loaded, keys, panels, fig), "bin_seconds": bin_s}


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
    # the request is an Input here (not State as in the other cards): a pick changes the
    # request, so the graph shows "loading" at once, and a remembered device whose data the
    # store already holds is drawn without a load (see the module docstring)
    app.clientside_callback(
        data.copy_js(NAME, _copy_body()),
        Output(card_id(NAME, MATCH, "graph"), "figure"),
        Output(card_id(NAME, MATCH, "graph"), "style"),
        Output(card_id(NAME, MATCH, "view"), "data"),
        Input(data.store_id(MATCH), "data"),
        Input(data.request_id(MATCH), "data"),
    )

    # Two callbacks, so that no callback with the request store as an Output depends on the
    # picker (which only this tab has): Dash resolves a callback for every tab content that
    # holds one of its Outputs; with the picker as an Input it threw on the other tabs (a
    # MATCH Input missing), and with the picker as its only Input it was left out there with
    # all its Outputs, the request store included, and so was every callback listening to the
    # request (the tab's load).
    #
    # fill_device: the request (each new tab content) -> the picker's options and value (the
    # request's device, or the remembered one); its first Output is the picker, so it exists
    # only on this tab.
    @app.callback(
        Output(card_id(NAME, MATCH, "device"), "options"),
        Output(card_id(NAME, MATCH, "device"), "value"),
        Input(data.request_id(MATCH), "data"),
        State("model", "data"),
        State(data.key_id(MATCH), "data"),
    )
    def fill_device(req, model, key_state):
        opts, value, _ = pick(req, None, model, key_state)
        return opts, value

    # pick_device: a picked device (or the remembered one put in by fill_device) -> the
    # request; no initial call, so the request store does not resolve it on other tabs.
    @app.callback(
        Output(data.request_id(MATCH), "data"),
        Input(card_id(NAME, MATCH, "device"), "value"),
        State(data.request_id(MATCH), "data"),
        State("model", "data"),
        State(data.key_id(MATCH), "data"),
        prevent_initial_call=True,
    )
    def pick_device(value, req, model, key_state):
        if value is None:
            return no_update
        return pick(req, value, model, key_state)[2]

    data.register_zoom(app, page, NAME)
