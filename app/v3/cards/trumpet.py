"""The annual trumpet plot card of a borehole tab (PLAN_v3-layout_COMPLETE.md T5; its own data:
PLAN_v3-trumpet.md T1): a year picker and the trumpet curve of that hydrological year
(``v3.plots.trumpet``, ported from webapp_grl_tsp).

Data: its own, independent of the period, Daily/Full and the zoom
-----------------------------------------------------------------
The card fetches the installation's whole daily record for the selected logger choice: one
/daily request set with ``installation=`` (``Client.installation_daily``, narrowed to the
logger when one is selected, as the tab's daily fetch), from the installation's first
measurement (``first_day``: the earliest "first" of the loggers that recorded it, from the
station model's devices, ``data.installation_loggers``) to today (UTC), in the client's usual
daily chunks; with All loggers the joined record (``join.join``, as the tab's), so the
trumpet covers a logger change. It does not use the tab's data (no ``store_part``, no
``NEEDS_DAILY``).

Its key is (scope, logger choice) (``trumpet_key``, the first two elements of the tab's key):
a revisit of the tab, another period, Daily/Full, a zoom or a comparison pick make no request;
another logger choice makes one, and a mast change makes new (empty) stores, so one too.

The components (dict ids, "scope" the tab's, so ``MATCH`` serves every borehole tab)
------------------------------------------------------------------------------------
Outside the tab content (``tab_stores(scope)``, put by ``v3.layout.tab_stores`` next to the
tab's own stores, for the tabs that have this card; they outlive a switch of tabs), as the
tab's stores of v3/cards/data.py:

    store_id(scope)  {"card": "trumpet-store", ...}  None, or {"key" (trumpet_key), "rev" (a
                     new id per load: the copy draws each load once, so a year picked
                     stays), "part": the part, see below}
    key_id(scope)    {"card": "trumpet-key", ...}    small: {"key" (None after an error, so
                     the next trigger retries), "pending" (a load in flight, as data.py's)}
    load_id(scope)   {"card": "trumpet-load", ...}   the trumpet request the loader loads, set
                     by the gates (``load_request``: key, scope, logger, station, devices)

Inside the card (``card_id(NAME, scope, part)``): "note", "body", "year" (dropdown), "graph",
"drawn" (dcc.Store: the trumpet store "rev" drawn).

How the callbacks resolve (the renderer's rules: v3/cards/data.py, tests/unit/test_v3_wiring.py)
-------------------------------------------------------------------------------------------------
The stores are made in one chunk with the tab stores, for every borehole tab, while no tab
content (request store, cards) may exist for them. A callback with one of these stores as an
Output (without ``prevent_initial_call``) or Input is resolved from that chunk, so it must find
all its parts there: the gate and the loader use only the outside stores and the page's
``model``. Only the copy, the drawing and the revisit gate use the card (their first Output, or
Input, is inside the tab content, so they run for the tab shown).

After the tab's own load: the gates (clientside; ``gate`` and ``revisit`` their Python references)
--------------------------------------------------------------------------------------------------
``GATE_JS``: Input the tab's data store (``data.store_id``; clientside, so the tab's data is
never sent to the server); State the page's ``model`` (station and devices) and the trumpet
key store; Outputs the load store and the key store. The tab store changes when the tab's own
load has landed (and with a pick's patch), so the trumpet's requests come after the tab's and
the cards above draw first; this happens also when the user has switched to another tab
meanwhile. It passes ``load_request`` of the tab store's key (what was loaded: its scope and
logger) to the load store unless

- the key has no logger ("none");
- the trumpet key store holds that key ("kept": nothing to do, not even a call to this
  server: another period, Daily/Full, a pick);
- that key is pending ("pending": a load in flight younger than ``data.PENDING_SECONDS``; a
  second call of the loader would make Dash drop the answer of the one in flight).

Passing marks the key pending; every answer of the loader clears the mark. When the stores are
made, the renderer runs it once for the new (empty) tab store: "none".

``REVISIT_JS``: Input the tab's request store (inside the tab content: it runs for each new
content, as the renderer runs a callback for an Input in a new chunk; ``prevent_initial_call``
keeps it from being resolved from the stores chunk); State the tab store, ``model`` and the
key store; Outputs the load store and the key store. When the tab store already holds the
request's key (a revisit: the tab's loader then makes no request and leaves the tab store
alone, so ``GATE_JS`` does not run), it does what ``GATE_JS`` does: "kept" normally, a load
after an error. Otherwise "wait": ``GATE_JS`` runs when the tab's load lands.

The load (``load_trumpet``, plain function ``load_outputs``)
------------------------------------------------------------
Input: the load store; Outputs: the trumpet store and the key store (all outside the tab
content, so the answer lands whatever tab is shown; called with None when the stores are
made: nothing to do). ``fetch_part`` gives the part; an ApiError (the client logged it) or any
other exception (logged here, once): the part is a note (``texts.TRUMPET_ERROR``) under the
request's key, so the card shows it, and the key store's key is None, so the next trigger (a
revisit, a tab load, a pick) retries.

Drawing (clientside, no request): ``COPY_JS`` (Input the trumpet store, State the request) puts
the part into the year picker, the note and the body, once per trumpet load ("rev", kept in
the "drawn" store); while the store holds another key (loading, or the tab's load has not
landed yet) the card says ``texts.CARD_LOADING``. ``DRAW_JS``: the year picked -> its figure.

The part (``trumpet_part``): {"note"} without data, else {"years", "default" (``all_trumpets``'
default_year: the latest year complete in "means" mode, else the latest), "options",
"figures": {mode: {year: figure}} of both modes, "trumpets": {mode: {year: trumpet dict}}
(``v2.trumpet.trumpet``: depths, max, min, mean, valid days, coverage, complete), "note":
None}, for every hydrological year with data (a few years x two modes x a few KB). The card
draws ``DRAWN_MODE``; the other mode and the per-year dicts are there for the mode switch, the
year label and the table (PLAN_v3-trumpet.md T2).

Requests per action: opening a borehole tab: one /daily request set over the record, after
the tab's own; another logger choice or mast: one; anything else: none.
"""
from __future__ import annotations

import datetime as dt
import json
import logging
import time
import uuid

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, State, dcc, html, no_update

from v2 import api_client, join
from v2 import callbacks as v2_callbacks
from v2 import layout as v2_layout
from v2 import texts as v2_texts
from v2 import trumpet as v2_trumpet

from .. import texts
from ..plots import trumpet as tr
from . import TabContext, card_id, data

logger = logging.getLogger("nuki.v3")

NAME = "trumpet"
STORE = "trumpet-store"
KEY = "trumpet-key"
LOAD = "trumpet-load"
DRAWN_MODE = "means"        # the mode drawn (T2 adds the switch)
DEVICE_FIELDS = ("id", "value", "label", "display_name", "station", "first", "last", "installations")


def store_id(scope) -> dict:
    return {"card": STORE, "scope": scope}


def key_id(scope) -> dict:
    return {"card": KEY, "scope": scope}


def load_id(scope) -> dict:
    return {"card": LOAD, "scope": scope}


def tab_stores(scope: str) -> list:
    """The card's stores outside the tab content (``v3.layout.tab_stores``)."""
    return [dcc.Store(id=store_id(scope), data=None), dcc.Store(id=key_id(scope), data=None),
            dcc.Store(id=load_id(scope), data=None)]


def layout(scope: str, tab: TabContext | None = None):
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        dcc.Store(id=card_id(NAME, scope, "drawn")),        # the trumpet store "rev" drawn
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


def year_label(year: int) -> str:
    return f"{year}–{year + 1}"


# ---- the gates (clientside; see the module docstring) -------------------------------------------

def trumpet_key(tab_key) -> list | None:
    """The trumpet's key, (scope, logger choice), of a tab store or request key (data.cache_key:
    scope, logger, start, end, mode); None without a logger."""
    if not tab_key or len(tab_key) < 2 or not tab_key[1]:
        return None
    return [tab_key[0], tab_key[1]]


def load_request(key: list, model) -> dict:
    """The trumpet request of a trumpet key (what the gates put into the load store): the
    station and its devices (``DEVICE_FIELDS``: what join.join and installation_loggers need)
    from the station model."""
    devices = [{k: d.get(k) for k in DEVICE_FIELDS} for d in (model or {}).get("devices") or []]
    return {"key": list(key), "scope": key[0], "logger": key[1], "station": (model or {}).get("station"),
            "devices": devices}


def gate(tab_store, model, key_state, now_ms: float):
    """(status, load store, key store) of ``GATE_JS`` for the tab store, the station model and
    the trumpet key store at ``now_ms`` (ms since the epoch): its Python reference (no_update:
    unchanged)."""
    key = trumpet_key((tab_store or {}).get("key"))
    if key is None:
        return "none", no_update, no_update
    text = json.dumps(key)
    if key_state and key_state.get("key") is not None and json.dumps(key_state["key"]) == text:
        return "kept", no_update, no_update
    pending = (key_state or {}).get("pending") or {}
    if pending.get("key") == text and now_ms - (pending.get("t") or 0) < data.PENDING_SECONDS * 1000:
        return "pending", no_update, no_update     # that load is in flight: its answer will land
    return "load", load_request(key, model), dict(key_state or {}, pending={"key": text, "t": now_ms})


def revisit(req, tab_store, model, key_state, now_ms: float):
    """(status, load store, key store) of ``REVISIT_JS``: ``gate`` when the tab store holds the
    request's key, else "wait" (its Python reference)."""
    if not req or not tab_store or tab_store.get("key") != req.get("key"):
        return "wait", no_update, no_update         # the tab's own load has not landed
    return gate(tab_store, model, key_state, now_ms)


_GATE_FN = """function trumpetGate(store, model, ks) {
  var dc = window.dash_clientside;
  var tk = store && store.key;
  if (!tk || tk.length < 2 || !tk[1]) { return [dc.no_update, dc.no_update]; }
  var want = [tk[0], tk[1]];
  var key = JSON.stringify(want);
  if (ks && ks.key !== null && ks.key !== undefined && JSON.stringify(ks.key) === key) {
    return [dc.no_update, dc.no_update];
  }
  var now = Date.now();
  var p = (ks && ks.pending) || {};
  if (p.key === key && now - (p.t || 0) < %d) { return [dc.no_update, dc.no_update]; }
  var fields = %s;
  var devices = ((model && model.devices) || []).map(function (d) {
    var out = {}; fields.forEach(function (f) { out[f] = d[f] === undefined ? null : d[f]; }); return out;
  });
  var load = {key: want, scope: want[0], logger: want[1], station: (model && model.station) || null,
              devices: devices};
  return [load, Object.assign({}, ks || {}, {pending: {key: key, t: now}})];
}""" % (data.PENDING_SECONDS * 1000, json.dumps(list(DEVICE_FIELDS)))

GATE_JS = "function (store, model, ks) {\n  return (" + _GATE_FN + ")(store, model, ks);\n}"

REVISIT_JS = ("function (req, store, model, ks) {\n"
              "  var dc = window.dash_clientside;\n"
              "  if (!req || !store || JSON.stringify(store.key) !== JSON.stringify(req.key)) {\n"
              "    return [dc.no_update, dc.no_update];\n"
              "  }\n"
              "  return (" + _GATE_FN + ")(store, model, ks);\n"
              "}")


# ---- the load -----------------------------------------------------------------------------------

def _day(value):
    try:
        return dt.date.fromisoformat(str(value)[:10]) if value else None
    except ValueError:
        return None


def first_day(source: dict, single: str | None) -> dt.date | None:
    """The installation's first measurement: the earliest "first" (else "last") of the loggers
    that recorded it (``data.installation_loggers`` of ``source``: "scope", "devices"), of
    the ``single`` logger only when one is selected; None without such a date."""
    loggers = data.installation_loggers(source)
    if single:
        loggers = [d for d in loggers if d.get("value") == single]
    days = [d for d in (_day(lg.get("first") or lg.get("last")) for lg in loggers) if d is not None]
    return min(days) if days else None


def trumpet_part(selected: list, hole: str) -> dict:
    """The part (see the module docstring) of ground temperature ``api_client.Selected`` with
    a DailySeries each; ``hole`` names the borehole in the legend."""
    if not any(len(s.series.time) for s in selected):
        return {"note": texts.TRUMPET_NO_DATA}
    trumpets = tr.trumpets(selected)
    years = trumpets["years"]
    if not years:
        return {"note": texts.TRUMPET_NO_DATA}
    figures = {mode: {str(y): tr.trumpet_figure(trumpets[mode][str(y)], hole, trumpets["x_range"][mode],
                                                trumpets["depth_max"]).to_plotly_json() for y in years}
               for mode in v2_trumpet.MODES}
    return {"years": years, "default": trumpets["default_year"],
            "options": [{"label": year_label(y), "value": y} for y in years],
            "figures": figures, "trumpets": {mode: trumpets[mode] for mode in v2_trumpet.MODES}, "note": None}


def fetch_part(client, req: dict, today: dt.date | None = None):
    """(part, DailyResult or None) of a trumpet request: /daily of the installation from
    ``first_day`` to ``today`` (default: today, UTC), joined; no request (None) without a
    first day. Raises ApiError."""
    scope, value = req["scope"], req.get("logger")
    single = None if v2_callbacks.is_all(value) else value
    devices = [d for d in req.get("devices") or [] if isinstance(d, dict)]
    first = first_day({"scope": scope, "devices": devices}, single)
    if first is None:
        return {"note": texts.TRUMPET_NO_DATA}, None
    today = today or dt.datetime.now(dt.timezone.utc).date()
    result = client.installation_daily(scope, first, max(first, today), logger_value=single)
    model = {"station": req.get("station"), "devices": devices}
    joined = join.join(api_client.split_by_logger(result.series, model))
    return trumpet_part(api_client.ground_temperature(joined.series), scope), result


def _store(key, part) -> dict:
    return {"key": key, "rev": uuid.uuid4().hex[:8], "part": part}


def load_outputs(client, req: dict | None):
    """(trumpet store, key store) of the loader (see the module docstring)."""
    if not req:             # the load store was made (a new station): nothing to load
        return no_update, no_update
    key = req.get("key")
    t0 = time.perf_counter()
    try:
        part, result = fetch_part(client, req)
    except api_client.ApiError as e:        # the client logged it
        return (_store(key, {"note": texts.TRUMPET_ERROR.format(reason=str(e))}),
                {"key": None, "pending": None})
    except Exception:       # a bug or an unexpected payload: logged once, the card says so
        logger.exception("v3 trumpet %s %s failed", req.get("scope"), req.get("logger"))
        return (_store(key, {"note": texts.TRUMPET_ERROR.format(reason=v2_texts.UNEXPECTED)}),
                {"key": None, "pending": None})
    if result is not None:
        logger.info("v3 trumpet %s %s: %d request(s), API %.2f s, %d bytes, %.2f s", req.get("scope"),
                    req.get("logger"), len(result.requests), result.wall_seconds, result.bytes,
                    time.perf_counter() - t0)
    return _store(key, part), {"key": key, "pending": None}


# ---- drawing (clientside) -----------------------------------------------------------------------

_FRESH_JS = ("  var want = req ? JSON.stringify([req.scope, req.logger]) : null;\n"
             "  var fresh = !!(tstore && want !== null && JSON.stringify(tstore.key) === want);\n")

COPY_JS = ("function (tstore, req, drawn) {\n"
           "  var dc = window.dash_clientside;\n"
           f"  var LOADING = {json.dumps(texts.CARD_LOADING)};\n"
           + _FRESH_JS +
           "  var rev = fresh && tstore.rev ? tstore.rev : null;\n"
           "  if (rev !== null && rev === drawn) {\n"
           "    return [dc.no_update, dc.no_update, dc.no_update, dc.no_update, dc.no_update];\n"
           "  }\n"
           "  var part = fresh ? (tstore.part || null) : null;\n"
           "  if (!part) { return [[], null, (req && req.logger) ? LOADING : '', {display: 'none'}, rev]; }\n"
           "  if (!part.figures) { return [[], null, part.note, {display: 'none'}, rev]; }\n"
           "  return [part.options, part.default, part.note, {}, rev];\n"
           "}")

DRAW_JS = ("function (year, tstore, req) {\n"
           "  var dc = window.dash_clientside;\n"
           + _FRESH_JS +
           "  var part = fresh ? tstore.part : null;\n"
           "  if (!part || !part.figures || year === null || year === undefined) { return dc.no_update; }\n"
           f"  var figs = part.figures[{json.dumps(DRAWN_MODE)}] || {{}};\n"
           "  return figs[String(year)] || dc.no_update;\n"
           "}")


def register(app, page) -> None:
    app.clientside_callback(
        GATE_JS,                # outside stores and the page only (module docstring)
        Output(load_id(MATCH), "data"),
        Output(key_id(MATCH), "data", allow_duplicate=True),
        Input(data.store_id(MATCH), "data"),
        State("model", "data"),
        State(key_id(MATCH), "data"),
        prevent_initial_call=True,      # still run once with None when the stores are made (Input)
    )
    app.clientside_callback(
        REVISIT_JS,             # Input inside the tab content: runs for each new content
        Output(load_id(MATCH), "data", allow_duplicate=True),
        Output(key_id(MATCH), "data", allow_duplicate=True),
        Input(data.request_id(MATCH), "data"),
        State(data.store_id(MATCH), "data"),
        State("model", "data"),
        State(key_id(MATCH), "data"),
        prevent_initial_call=True,
    )

    @app.callback(
        Output(store_id(MATCH), "data"),
        Output(key_id(MATCH), "data"),
        Input(load_id(MATCH), "data"),
        prevent_initial_call=True,
    )
    def load_trumpet(req):
        return load_outputs(page.client, req)

    app.clientside_callback(
        COPY_JS,                # once per trumpet load: a year picked stays
        Output(card_id(NAME, MATCH, "year"), "options"),       # first: inside the tab content
        Output(card_id(NAME, MATCH, "year"), "value"),
        Output(card_id(NAME, MATCH, "note"), "children"),
        Output(card_id(NAME, MATCH, "body"), "style"),
        Output(card_id(NAME, MATCH, "drawn"), "data"),
        Input(store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        State(card_id(NAME, MATCH, "drawn"), "data"),
    )
    app.clientside_callback(
        DRAW_JS,
        Output(card_id(NAME, MATCH, "graph"), "figure"),
        Input(card_id(NAME, MATCH, "year"), "value"),
        State(store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        prevent_initial_call=True,
    )
