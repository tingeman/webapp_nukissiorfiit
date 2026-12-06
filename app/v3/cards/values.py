"""The "Show values" fold of the v3 plot cards (PLAN_v3-trumpet.md T2): a closed ``html.Details``
under a plot, holding a small table of the values drawn, which a clientside callback fills
(the trumpet: the year and mode shown; the profile: the day shown).

    fold(table_id)                    -> the fold (Summary ``texts.VALUES_SHOW``, then an empty
                                         Div ``table_id`` the callback fills)
    TABLE_FN                          JS: ``function valuesTable(title, head, rows, empty)``
                                      -> the table as a component dict
    table(title, head, rows, empty)   its Python reference: the same components

Why components built in the browser: the values follow a slider and a switch with no request
(not even to this server), so the table is made where the drawing is made. A clientside
callback may return components as plain dicts ({"type", "namespace", "props"}), which the
renderer mounts as it mounts a server callback's components; an html table needs nothing
but dash_html_components, which every page loads. (A ``dash_table.DataTable`` fed rows would
do too, but Dash 4.3 warns that it will be removed, AG Grid instead; and an AG Grid inside a
closed <details> gets no width until it opens. Plain rows have neither problem.) The cells are
text, formatted by the caller (the trumpet: on the server, in the part; the profile: in its
drawing callback).

The fold is never re-rendered by the callbacks (they fill its inner Div only), so it stays
open or closed as the user left it while the slider moves; a new tab content makes it anew,
closed. ``open`` is not set (React then leaves the browser's own toggle alone).
"""
from __future__ import annotations

import json

from dash import html

from .. import texts

TABLE_CLASS = "table table-sm table-striped table-hover nuki-v3-values-table mb-0"


def fold(table_id: dict):
    return html.Details([
        html.Summary(texts.VALUES_SHOW),
        html.Div(id=table_id, className="nuki-v3-values"),
    ], className="nuki-v3-fold")


def table(title: str, head: list, rows: list, empty: str):
    """The components of ``TABLE_FN`` (the same structure, for the tests and any server use):
    the title and a table of ``head`` and ``rows`` (lists of texts); ``empty`` (a note)
    without rows."""
    if not rows:
        return html.Div(empty, className="nuki-info")
    return html.Div([
        html.Div(title, className="nuki-v3-values-title"),
        html.Table([html.Thead(html.Tr([html.Th(h) for h in head])),
                    html.Tbody([html.Tr([html.Td(c) for c in row]) for row in rows])],
                   className=TABLE_CLASS),
    ])


TABLE_FN = """function valuesTable(title, head, rows, empty) {
  var el = function (type, children, className) {
    var props = {children: children};
    if (className) { props.className = className; }
    return {type: type, namespace: "dash_html_components", props: props};
  };
  if (!rows || !rows.length) { return el("Div", empty, "nuki-info"); }
  var cells = function (type, row) { return row.map(function (c) { return el(type, c); }); };
  return el("Div", [
    el("Div", title, "nuki-v3-values-title"),
    el("Table", [el("Thead", el("Tr", cells("Th", head))),
                 el("Tbody", rows.map(function (row) { return el("Tr", cells("Td", row)); }))],
       %s)
  ]);
}""" % json.dumps(TABLE_CLASS)
