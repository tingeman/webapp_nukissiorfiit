"""The download card (docs/archive/PLAN_v3-layout_COMPLETE.md, "Download", T9): station level, below the
tabs (scope ``tabs.STATION``). The same form and behaviour as the v2 page's download card
(``v2.layout.download_section``): the year range, the "toggle all" box, one checkbox per
recording device (logger) of the chosen mast, the button; the .xlsx comes from
``v2.download.export`` unchanged.

The callback bodies are v2's module-level helpers (``v2.callbacks.download_ticks``,
``download_years``, ``download_file``); this module only wires them to the card's dict ids
(``cards.card_id(NAME, scope, part)``, parts below) and the page's ``mast`` and ``masts``:

    masts (the mast's loggers have arrived), "all", "loggers"
        -> the logger options and ticks, the "all" box (download_ticks: the mast resets to all
           ticked; "all" ticks all or none; unticking one unticks "all")
    "loggers" -> the year dropdowns "from"/"to": the ticked loggers' first..last year
    "button"  -> "file" (dcc.send_bytes) and "message"; the button is disabled while it runs

Requests: none until the button is clicked; then exactly v2's download (the ticked loggers
one after the other, /raw then /daily, at most max_parallel chunks in flight, no chunk started
after the time budget). The budget is ``PageContext.download_budget_s``, else
DOWNLOAD_TIME_BUDGET_S of config.settings, read at each download (as v2).

Parts: from, to, all, loggers, button, message, file.
"""
from __future__ import annotations

import logging

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, ctx, dcc, html, no_update

from v2 import callbacks as v2_callbacks
from v2 import texts as v2_texts

from .. import texts
from . import PageContext, TabContext, card_id

NAME = "download"
logger = logging.getLogger("nuki.v3")

# the trigger names v2's download_ticks expects, by part
_TRIGGERS = {"all": "download-all", "loggers": "download-loggers"}


def _id(scope, part):
    return card_id(NAME, scope, part)


def _field(label: str, control, **col):
    return dbc.Col([dbc.Label(label, className="nuki-label"), control], **col)


def layout(scope: str, tab: TabContext | None = None):      # noqa: ARG001  (same for every tab)
    """The card: title, intro, the year dropdowns, the "all" box and the logger checklist,
    the button, its message and the dcc.Download (v2's form, laid out for the full width)."""
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        html.P(texts.DOWNLOAD_INTRO, className="nuki-download-intro"),
        dbc.Row([
            _field(texts.DOWNLOAD_FROM, dcc.Dropdown(id=_id(scope, "from"), options=[], clearable=False),
                   xs=6, md=3, xl=2),
            _field(texts.DOWNLOAD_TO, dcc.Dropdown(id=_id(scope, "to"), options=[], clearable=False),
                   xs=6, md=3, xl=2),
        ], className="g-2 mb-3"),
        html.Div([
            dbc.Label(texts.DOWNLOAD_LOGGERS, className="nuki-label"),
            dbc.Checklist(id=_id(scope, "all"), options=[{"label": texts.DOWNLOAD_ALL,
                                                          "value": v2_callbacks.DOWNLOAD_ALL}],
                          value=[v2_callbacks.DOWNLOAD_ALL], className="nuki-download-all"),
            dbc.Checklist(id=_id(scope, "loggers"), options=[], value=[], className="nuki-download-loggers"),
        ], className="mb-3"),
        dbc.Button(texts.DOWNLOAD_BUTTON, id=_id(scope, "button"), color="primary", n_clicks=0),
        html.Div(id=_id(scope, "message"), className="nuki-download-message mt-2"),
        dcc.Download(id=_id(scope, "file")),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def trigger_name(triggered_id):
    """v2's trigger name ("download-all", "download-loggers") of the card part that changed;
    None for anything else (the masts store: reset to all)."""
    if isinstance(triggered_id, dict):
        return _TRIGGERS.get(triggered_id.get("part"))
    return None


def budget(page: PageContext) -> float:
    if page.download_budget_s is not None:
        return page.download_budget_s
    import config       # app/config.py (top-level module)
    return config.settings.download_time_budget_s


def register(app, page: PageContext) -> None:
    client = page.client

    @app.callback(
        Output(_id(MATCH, "loggers"), "options"),
        Output(_id(MATCH, "loggers"), "value"),
        Output(_id(MATCH, "all"), "value"),
        Input("masts", "data"),         # the mast's loggers have arrived (v3 fill_mast)
        Input(_id(MATCH, "all"), "value"),
        Input(_id(MATCH, "loggers"), "value"),
        State("mast", "value"),
    )
    def tick_download_loggers(masts, all_value, values, mast_name):
        return v2_callbacks.download_ticks(trigger_name(ctx.triggered_id),
                                           v2_callbacks.find_mast(masts, mast_name), all_value, values)

    @app.callback(
        Output(_id(MATCH, "from"), "options"),
        Output(_id(MATCH, "from"), "value"),
        Output(_id(MATCH, "to"), "options"),
        Output(_id(MATCH, "to"), "value"),
        Input(_id(MATCH, "loggers"), "value"),
        State("mast", "value"),
        State("masts", "data"),
    )
    def set_download_years(values, mast_name, masts):
        options, first, last = v2_callbacks.download_years(v2_callbacks.find_mast(masts, mast_name), values)
        return options, first, options, last

    @app.callback(
        Output(_id(MATCH, "file"), "data"),
        Output(_id(MATCH, "message"), "children"),
        Input(_id(MATCH, "button"), "n_clicks"),
        State("mast", "value"),
        State(_id(MATCH, "loggers"), "value"),
        State(_id(MATCH, "from"), "value"),
        State(_id(MATCH, "to"), "value"),
        State("masts", "data"),
        running=[(Output(_id(MATCH, "button"), "disabled"), True, False),
                 (Output(_id(MATCH, "button"), "children"), texts.DOWNLOAD_RUNNING, texts.DOWNLOAD_BUTTON)],
        prevent_initial_call=True,
    )
    def make_download(_clicks, mast_name, values, from_year, to_year, masts):
        try:
            return v2_callbacks.download_file(client, masts, mast_name, values, from_year, to_year, budget(page))
        except Exception:   # a bug or an unexpected payload: message, log, page stays usable
            logger.exception("v3 download %s %s-%s %s failed", mast_name, from_year, to_year, values)
            return no_update, dbc.Alert(v2_texts.UNEXPECTED, color="danger", className="nuki-alert mb-3",
                                        dismissable=False)
