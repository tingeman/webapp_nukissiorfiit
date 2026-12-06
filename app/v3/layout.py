"""Layout of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T3). Like the v2 layout it makes no API
call: the mast list, the station model and the tabs are filled by callbacks after the page
has loaded, so GET /app/nuki/v3/ never depends on the API.

Component ids (string ids are the page's; the cards' ids are dicts, see v3/cards/__init__.py):

    url              page location; its first render loads the mast catalogue
    masts            dcc.Store: the mast list, a mast with its "loggers" once chosen (as v2)
    model            dcc.Store: the chosen mast's station model (api_client.station_model)
    tab-stores       holds three dcc.Stores per tab, ids tabs.store_id(scope),
                     tabs.key_id(scope) and cards.data.load_id(scope), plus the stores of
                     cards with their own data (a borehole tab: the trumpet's four,
                     v3/cards/trumpet.py), made anew for each station model (the per-tab
                     data cache, v3/cards/data.py)
    tab-stores-rev   dcc.Store: set with tab-stores (the station), so the tab content is
                     built after the new stores exist
    banner           the "under construction" note (v2's, shared), with a link to the v2 page
    masts-message    problem with the mast list, the mast's loggers or its station model
    mast, logger, period, resolution   the controls, v2's (v2.layout.controls); the
                     logger's default here is "All loggers" when the mast has 2 or more
    tabs             dcc.Tabs: one tab per installation, then Recording devices (value: the
                     tab's scope, tabs.py); children only labels, the content is tab-content
    tabs-note        why some tabs are greyed out (a single logger is selected)
    tab-content      the active tab's header and cards (built by a callback: lazy); cards
                     full width, or side by side on wide windows (``tabs.card_rows``)
    station-cards    the station-level cards below the tabs (the download, T9)
"""
from __future__ import annotations

import dash_bootstrap_components as dbc
from dash import dcc, html

from v2 import layout as v2_layout

from . import tabs, texts
from .cards import data


def banner(current_url: str):
    return v2_layout.banner(texts.BANNER_LINK, current_url)


def tab_section():
    return dbc.Card(dbc.CardBody([
        dcc.Tabs(id="tabs", value=None, children=[], className="nuki-v3-tabs"),
        html.Div(id="tabs-note", className="nuki-info mt-2"),
        # the spinner for building the tab content only: Dash's Loading also reacts to its
        # descendants' callbacks, which would blank the whole tab during a load, a pick or a
        # zoom (they have their own spinners: the tab status, the graphs)
        dcc.Loading(html.Div(texts.TABS_EMPTY, id="tab-content", className="nuki-v3-tab-content mt-3"),
                    type="circle", delay_show=300, target_components={"tab-content": "children"}),
    ]), className="nuki-card mb-3")


def station_cards():
    return html.Div([tabs.card(name).layout(tabs.STATION, tabs.tab_context(None, tabs.STATION, None))
                     for name in tabs.card_names(tabs.STATION)], id="station-cards")


def _date(value) -> str:
    return str(value)[:10] if value else texts.TAB_DATE_UNKNOWN


def tab_header(tab):
    """The header of a tab's content: its label, the installation's dates, and a note when
    the selected logger recorded nothing there."""
    inst = tab.installation
    if inst is None:        # Recording devices
        return html.Div([html.H2(texts.TAB_DEVICES, className="nuki-heading"),
                         html.P(texts.TAB_DEVICES_INTRO, className="nuki-info")])
    lines = []
    if inst.get("decommissioned_at"):
        lines.append(texts.TAB_DECOMMISSIONED.format(start=_date(inst.get("commissioned_at")),
                                                     end=_date(inst.get("decommissioned_at"))))
    elif inst.get("commissioned_at"):
        lines.append(texts.TAB_COMMISSIONED.format(start=_date(inst["commissioned_at"])))
    children = [html.H2(texts.TAB_LABEL.format(label=inst.get("label") or inst["identifier"],
                                               kind=tabs.kind_label(inst.get("kind"))),
                        className="nuki-heading")]
    if lines:
        children.append(html.P(" ".join(lines), id="tab-dates", className="nuki-info"))
    if tab.disabled:
        children.append(dbc.Alert(texts.TAB_NOT_RECORDED, id="tab-not-recorded", color="secondary",
                                  className="nuki-alert mb-3"))
    return html.Div(children)


def card_row(cards: list):
    """A row of cards side by side on wide windows (``tabs.ROW_COL``), stacked below; the cards'
    tops aligned, their heights their own."""
    return dbc.Row([dbc.Col(c, **tabs.ROW_COL) for c in cards], className="gx-3 align-items-start nuki-v3-card-row")


def tab_content(model, scope, logger_value, status=None):
    """The content of one tab: header, ``status`` (the tab's data request and status, see
    v3/cards/data.py; left out when None or when the tab is disabled) and cards (none when the
    tab is disabled), in the rows of ``tabs.card_rows``."""
    tab = tabs.tab_context(model, scope, logger_value)
    if tab.installation is None and scope != tabs.DEVICES:
        return texts.TABS_EMPTY
    children = [tab_header(tab)]
    if not tab.disabled:
        if status is not None:
            children.append(status)
        for row in tabs.card_rows(scope, tab.kind):
            cards = [tabs.card(name).layout(scope, tab) for name in row]
            children.append(cards[0] if len(cards) == 1 else card_row(cards))
    return html.Div(children, className="nuki-v3-tab")


def tab_stores(model):
    """The empty stores of each tab of the station model: its data store (tabs.store_id), its
    key store (tabs.key_id) and its load store (data.load_id), see v3/cards/data.py; then
    those of its cards that have stores of their own (``tab_stores(scope)`` of the card
    module: the trumpet's, v3/cards/trumpet.py)."""
    out = []
    for it in tabs.tab_items(model, None):
        scope = it["scope"]
        out += [dcc.Store(id=tabs.store_id(scope), data=None), dcc.Store(id=tabs.key_id(scope), data=None),
                dcc.Store(id=data.load_id(scope), data=None)]
        for name in tabs.card_names(scope, (it["installation"] or {}).get("kind")):
            module = tabs.card(name)
            if hasattr(module, "tab_stores"):
                out += module.tab_stores(scope)
    return out


def build(current_url: str):
    """The page. ``current_url``: the current (v2) page, linked from the banner."""
    return html.Div([
        dcc.Location(id="url", refresh=False),
        dcc.Store(id="masts"),
        dcc.Store(id="model"),
        html.Div(id="tab-stores"),
        dcc.Store(id="tab-stores-rev"),
        html.Header(dbc.Container([
            html.H1(texts.TITLE, className="nuki-title"),
            html.Div([dbc.Badge(texts.BADGE, color="warning", className="text-dark me-2"),
                      html.Span(texts.SUBTITLE, className="nuki-subtitle")]),
        ], fluid="xl"), className="nuki-header"),
        dbc.Container([
            banner(current_url),
            html.Div(id="masts-message"),
            v2_layout.controls(),
            tab_section(),
            station_cards(),
            html.Footer(texts.FOOTER, className="nuki-footer"),
        ], fluid="xl", className="nuki-main"),
    ])
