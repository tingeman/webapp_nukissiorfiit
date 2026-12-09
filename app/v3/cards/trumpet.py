"""The annual trumpet plot card of a borehole tab (PLAN_v3-layout_COMPLETE.md T5; its own data:
PLAN_v3-trumpet.md T1; its controls: T2): a year slider, a Means / Daily extremes switch, the
trumpet curve of that hydrological year (``v3.plots.trumpet``) and its values folded under it,
as the webapp_grl_tsp app's trumpet section (``callbacks.year_marks``, ``year_label``,
``trumpet_table``, ``draw_year``; ``layout.trumpet_section``), drawn in the browser.

Data: its own, independent of the period, Daily/Full and the zoom
-----------------------------------------------------------------
The card fetches the installation's whole daily record for the selected logger choice: one
/daily request set with ``installation=`` (``Client.installation_daily``, narrowed to the
logger when one is selected, as the tab's daily fetch), from the installation's first
measurement (``first_day``: the earliest first day of the loggers that recorded it,
``data.installation_loggers`` of the station model's devices: a device's first measurement at
that installation, its "firsts" entry (``api_client.station_model``: from the time series
times of its sensors there), else its device-wide "first"; a logger with neither is left
out, and without any such day the card shows the no-data note, no request) to today (UTC),
in the client's usual daily chunks; with All loggers the joined record (``join.join``, as the
tab's), so the trumpet covers a logger change. It does not use the tab's data (no ``store_part``, no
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
                     by the gates (``load_request``: key, scope, logger, station, label,
                     devices, depth_max)
    view_id(scope)   {"card": "trumpet-view", ...}   what is shown: None, or {"rev" (of the
                     trumpet store drawn), "year", "mode"}, written by the drawing; the copy
                     reads it, so a revisit of the tab (a new card) shows the same year and
                     mode again (see "Drawing")

Inside the card (``card_id(NAME, scope, part)``): "note", "body", "year" (dcc.Slider), "label"
(the info line under the plot), "mode" (RadioItems), "graph", "table" (the "Show values"
fold's content, v3/cards/values.py), "drawn" (dcc.Store: the trumpet store "rev" drawn).

How the callbacks resolve (the renderer's rules: v3/cards/data.py, tests/unit/test_v3_wiring.py)
-------------------------------------------------------------------------------------------------
The stores are made in one chunk with the tab stores, for every borehole tab, while no tab
content (request store, cards) may exist for them. A callback with one of these stores as an
Output (without ``prevent_initial_call``) or Input is resolved from that chunk, so it must find
all its parts there: the gate and the loader use only the outside stores and the page's
``model``. Only the copy, the drawing and the revisit gate use the card (their first Output, or
Input, is inside the tab content, so they run for the tab shown); the drawing's Output to the
view store comes after its card Outputs, with ``prevent_initial_call``, so the stores chunk
does not resolve it.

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
- the tab store holds an error ("error": the tab's load failed; its next successful load
  changes the tab store again, and the trumpet loads then);
- that key is pending ("pending": a load in flight younger than ``data.PENDING_SECONDS``; a
  second call of the loader would make Dash drop the answer of the one in flight);
- the trumpet key store holds that key and no load (of another key) is in flight ("kept":
  nothing to do, not even a call to this server: another period, Daily/Full, a pick).

Passing marks the key pending (``data.key_text``: as ``JSON.stringify`` writes it); every
answer of the loader clears the mark. When the stores are made, the renderer runs it once for
the new (empty) tab store: "none".

Logger A loaded, then B (its trumpet load starts: pending B, key A), then back to A before B's
answer: the key store's key is still A, but B's answer would overwrite it. So with a live
pending mark of another key the gate passes A's request: the new loader call makes Dash drop
B's answer (a newer call of the same MATCH callback replaces the one in flight), and A is
fetched again. A refetch, not a restore from the store: whether the trumpet store still holds
A when the answer lands cannot be known here (B's answer may have been applied between this
gate reading its State and the new call; a restore would then leave B's data under key A for
good), and it costs what A -> B -> A costs anyway once B has landed (the key store holds one
key).

``REVISIT_JS``: Input the tab's request store (inside the tab content: it runs for each new
content, as the renderer runs a callback for an Input in a new chunk; ``prevent_initial_call``
keeps it from being resolved from the stores chunk); State the tab store, ``model`` and the
key store; Outputs the load store and the key store. When the tab store already holds the
request's key (a revisit: the tab's loader then makes no request and leaves the tab store
alone, so ``GATE_JS`` does not run), it does what ``GATE_JS`` does: "kept" normally, a load
after a trumpet error, nothing after an error of the tab's load. Otherwise "wait": ``GATE_JS``
runs when the tab's load lands.

The load (``load_trumpet``, plain function ``load_outputs``)
------------------------------------------------------------
Input: the load store; Outputs: the trumpet store and the key store (all outside the tab
content, so the answer lands whatever tab is shown; called with None when the stores are
made: nothing to do). ``fetch_part`` gives the part; an ApiError (the client logged it) or any
other exception (logged here, once): the part is a note (``texts.TRUMPET_ERROR``) under the
request's key, so the card shows it, and the key store's key is None, so the next trigger (a
revisit, a tab load, a pick) retries.

Drawing (clientside, no request, not even to this server)
---------------------------------------------------------
``COPY_JS`` (Input the trumpet store; State the request, the "drawn" store and the view store)
sets up the slider (min, max, marks, value), the mode switch, the note and the body, once per
trumpet load ("rev", kept in the "drawn" store: a comparison pick or another period, which
leave the trumpet store alone, change nothing); while the store holds another key (loading,
or the tab's load has not landed yet) the card says ``texts.CARD_LOADING``. The year: the
view store's year when the view store holds this load's rev (a revisit of the tab: the new
card shows what the old one showed), else the part's default. The mode: the view store's
(kept across loads, as a setting; ``DEFAULT_MODE`` at first).

``DRAW_JS`` (Inputs the slider, the switch and the "drawn" store, so a new load draws even
when its year and mode equal the last ones; State the trumpet store and the request): the
figure, the info line under the plot and the table of that year and mode, all from the part,
and the view store {"rev", "year", "mode"}.

The slider (webapp_grl_tsp's): every year with data as a mark (``year_marks``: labels thinned
to ``MAX_YEAR_LABELS``, the years incomplete in "means" mode grey and italic, ``step=None``:
only the marks can be picked), ``included=False``, ``updatemode="mouseup"``. The info line
under the plot (``year_label``, T6), as the profile's: the data used (``source_text``: the
installation's label, the logger, or "All loggers: …" and "(joined by depth)" for more than
one; then ``record_text``: "daily data <first> to <last>", the record's days with data), then
"hydrological year 2023–2024 (1 August to 31 July), daily means" (or "daily extremes"), plus
"incomplete: N % of the days" when the year is incomplete in the mode shown, joined by " · ".
The table (``year_table``): depth, max, min, mean, valid days of the year and mode, titled
with the period and the mode, in the "Show values" fold (closed).

Size (PLAN_v3-trumpet.md T8): ``v3.plots.style.TRUMPET_STYLE``: the plot 450 px tall and at
most 562 px wide (``PlotStyle.graph_style``), left-aligned; the tab places this card next to
the profile on wide windows (``v3.tabs.ROWS``).

Order and alignment (T6): title, the slider row, the plot, the info line, the button row (the
Means / Daily extremes switch), "Show values", as the profile card. The slider row has the
profile's slider row's height (``.nuki-v3-slider-row``, v3.css) and the figure the profile's
height and margins (both styles derive from ``v3.plots.style.SQUARE_BASE``); its depth axis
reaches the deeper of the record's depths and the load request's ``depth_max`` (the
installation's depth from the station model, ``data.installation_depth``, which the gates put
in with ``DEPTH_FN``, its browser twin), as the profile's, so a depth sits at the same height
in both plots.

The part (``trumpet_part``): {"note"} without data, else {"years", "default" (``all_trumpets``'
default_year: the latest year complete in "means" mode, else the latest), "min", "max",
"marks" (the slider's), "figures": {mode: {year: figure}}, "labels": {mode: {year: the info
line}}, "tables": {mode: {year: {"title", "rows" (texts)}}},
"note": None}, for every hydrological year with data and both modes (a few years x two modes
x a few KB; the table cells are formatted here, so the browser only lays them out).

The year band in the time series (PLAN_v3-trumpet.md T3): the slider's value
(``card_id(NAME, scope, "year")``, inside the tab content, as the time series card) is the
year shown, and it is None whenever the card shows no trumpet (loading, an error, no data:
``COPY_JS``), so the band follows it alone. The time series card draws the band
(``gt_timeseries.MARKS_JS``, an Input on this slider) with ``BAND_FN``, the browser twin of
``v3.plots.trumpet.time_band`` (``year_band``'s style, named, clipped to the data).

Requests per action: opening a borehole tab: one /daily request set over the record, after
the tab's own (none while the tab's load fails); another logger choice or mast: one (also
back to a logger whose trumpet is loaded while another logger's trumpet loads: see the
gate); anything else: none.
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
from ..plots import common_depth
from ..plots import trumpet as tr
from ..plots.style import TRUMPET_STYLE
from . import TabContext, card_id, data, values

logger = logging.getLogger("nuki.v3")

NAME = "trumpet"
STORE = "trumpet-store"
KEY = "trumpet-key"
LOAD = "trumpet-load"
VIEW = "trumpet-view"
MODES = v2_trumpet.MODES            # ("means", "extremes")
DEFAULT_MODE = "means"
MODE_NAMES = {"means": texts.TRUMPET_MODE_MEANS, "extremes": texts.TRUMPET_MODE_EXTREMES}
MAX_YEAR_LABELS = 12                # slider labels (webapp_grl_tsp callbacks.MAX_YEAR_LABELS)
INCOMPLETE_MARK = {"color": "#adb5bd", "fontStyle": "italic"}      # an incomplete year's mark
TABLE_HEAD = [texts.TRUMPET_TABLE_DEPTH, texts.TRUMPET_TABLE_MAX, texts.TRUMPET_TABLE_MIN,
              texts.TRUMPET_TABLE_MEAN, texts.TRUMPET_TABLE_DAYS]
DEVICE_FIELDS = ("id", "value", "label", "display_name", "station", "first", "last", "installations", "firsts")


def store_id(scope) -> dict:
    return {"card": STORE, "scope": scope}


def key_id(scope) -> dict:
    return {"card": KEY, "scope": scope}


def load_id(scope) -> dict:
    return {"card": LOAD, "scope": scope}


def view_id(scope) -> dict:
    return {"card": VIEW, "scope": scope}


def tab_stores(scope: str) -> list:
    """The card's stores outside the tab content (``v3.layout.tab_stores``)."""
    return [dcc.Store(id=store_id(scope), data=None), dcc.Store(id=key_id(scope), data=None),
            dcc.Store(id=load_id(scope), data=None), dcc.Store(id=view_id(scope), data=None)]


def layout(scope: str, tab: TabContext | None = None):
    mode = dbc.RadioItems(
        id=card_id(NAME, scope, "mode"), value=DEFAULT_MODE,
        options=[{"label": MODE_NAMES[m], "value": m} for m in MODES],
        className="btn-group", inputClassName="btn-check",
        labelClassName="btn btn-outline-primary btn-sm", labelCheckedClassName="active")
    slider = dcc.Slider(
        id=card_id(NAME, scope, "year"), min=0, max=1, step=None, marks={}, value=None,
        included=False, allow_direct_input=False, updatemode="mouseup")
    return dbc.Card(dbc.CardBody([
        html.Div(texts.CARD_TITLES[NAME], className="nuki-card-title"),
        dcc.Store(id=card_id(NAME, scope, "drawn")),        # the trumpet store "rev" drawn
        html.Div(texts.CARD_LOADING, id=card_id(NAME, scope, "note"), className="nuki-profile-note"),
        html.Div([
            html.Div([      # the same height as the profile's (v3.css): the plots line up
                dbc.Label(texts.TRUMPET_YEAR, className="nuki-label"),
                html.Div(slider, className="nuki-v3-year-slider"),
            ], className="nuki-v3-slider-row"),
            # explicit height: created inside the hidden body
            dcc.Graph(id=card_id(NAME, scope, "graph"), config=v2_layout.CONFIG,
                      style=TRUMPET_STYLE.graph_style(), figure=tr.empty_figure("", TRUMPET_STYLE.height)),
            html.Div(id=card_id(NAME, scope, "label"), className="nuki-info nuki-v3-plot-info"),
            html.Div([dbc.Label(texts.TRUMPET_MODE, className="nuki-label"),
                      html.Div(mode, title=texts.TRUMPET_MODE_HELP)], className="nuki-v3-button-row"),
            values.fold(card_id(NAME, scope, "table")),
        ], id=card_id(NAME, scope, "body"), style={"display": "none"}),
    ]), id=card_id(NAME, scope), className="nuki-card nuki-v3-card mb-3")


def period_text(year: int) -> str:
    """'2023–2024': hydrological year ``year`` (1 August ``year`` to 31 July ``year + 1``)."""
    return f"{year}–{year + 1}"


def year_marks(trumpets: dict) -> dict:
    """The slider's marks ({"2023": {"label", "style"}}) of ``all_trumpets``: every year with
    data, labels thinned to at most MAX_YEAR_LABELS (the last always labelled), the years
    incomplete in "means" mode grey and italic (webapp_grl_tsp ``callbacks.year_marks``)."""
    years = trumpets["years"]
    step = max(1, -(-len(years) // MAX_YEAR_LABELS))
    marks = {}
    for i, y in enumerate(years):
        complete = trumpets["means"][str(y)]["complete"]
        show = i % step == 0 or i == len(years) - 1
        marks[str(y)] = {"label": str(y) if show else "", "style": {} if complete else dict(INCOMPLETE_MARK)}
    return marks


def year_label(t: dict, mode: str, prefix: str | None = None) -> str:
    """The info line under the plot of a ``v2.trumpet.trumpet`` dict shown in ``mode``:
    ``prefix`` (the data used, ``record_text``), then "hydrological year 2023–2024 (1 August to
    31 July), daily means", then "incomplete: 86 % of the days" when the year is incomplete in
    that mode (webapp_grl_tsp ``callbacks.year_label``'s coverage text), joined by " · " (the
    profile's separator, ``v2.texts.HEADING_SEP``); capitalised without a prefix."""
    year = texts.TRUMPET_INFO.format(period=period_text(t["year"]), mode=texts.TRUMPET_INFO_MODES[mode])
    parts = [prefix, year] if prefix else [year[:1].upper() + year[1:]]
    if not t["complete"]:
        parts.append(texts.TRUMPET_INCOMPLETE.format(coverage=tr.coverage_text(t)))
    return v2_texts.HEADING_SEP.join(parts)


def source_text(req: dict, loggers: list) -> str:
    """The data the trumpet uses, as the profile's source (``v3.cards.gt_profile.store_part``:
    the installation's label, then ``data.who``'s logger part): "Borehole SIS2024-03 · CR300_M6
    (12096)" for a single logger (its short label), "Borehole SIS2024-03 · All loggers: Tekbox
    (…); CR300_M6 (12096) (joined by depth)" for All loggers, ``loggers`` the loggers whose
    data the joined record holds (``join.Joined.loggers``, in order; "joined by depth" only for
    more than one)."""
    value = req.get("logger")
    if value and not v2_callbacks.is_all(value):
        device = next((d for d in req.get("devices") or [] if isinstance(d, dict) and d.get("value") == value), None)
        who = join.short_label(device) if device else str(value)
    else:
        names = [join.short_label(d) for d in loggers or []]
        who = v2_texts.HEADING_ALL.format(loggers="; ".join(names) or v2_texts.INFO_NO_LOGGER)
        if len(names) > 1:
            who = texts.TRUMPET_JOINED.format(who=who)
    return v2_texts.HEADING_SEP.join([req.get("label") or req.get("scope") or "", who])


def record_text(source: str | None, first: str, last: str) -> str:
    """The info line's prefix: ``source`` (``source_text``), then "daily data 2024-10-14 to
    2026-12-05" (the record's first and last day with data)."""
    record = texts.TRUMPET_RECORD.format(start=first, end=last)
    return v2_texts.HEADING_SEP.join([source, record]) if source else record


def _value(v) -> str:
    return "" if v is None else f"{v:.2f}"


def year_table(t: dict, mode: str) -> dict:
    """The table of a ``v2.trumpet.trumpet`` dict: {"title", "rows"} (texts; rows: depth, max,
    min, mean, valid days, as webapp_grl_tsp ``callbacks.trumpet_table``; no rows for a year
    without values: the browser shows TRUMPET_TABLE_EMPTY)."""
    rows = [[f"{d:g}", _value(mx), _value(mn), _value(me), str(n)]
            for d, mx, mn, me, n in zip(t["depths"], t["max"], t["min"], t["mean"], t["valid_days"])]
    return {"title": texts.TRUMPET_TABLE_TITLE.format(period=period_text(t["year"]), mode=MODE_NAMES[mode]),
            "rows": rows}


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
    and the installation's label (``data.installation_label``: the info line starts with it, as
    the profile's) and depth (``data.installation_depth``: the depth axis reaches it, as the
    profile's) from the station model."""
    devices = [{k: d.get(k) for k in DEVICE_FIELDS} for d in (model or {}).get("devices") or []]
    return {"key": list(key), "scope": key[0], "logger": key[1], "station": (model or {}).get("station"),
            "label": data.installation_label(model, key[0]), "devices": devices,
            "depth_max": data.installation_depth(model, key[0])}


def gate(tab_store, model, key_state, now_ms: float):
    """(status, load store, key store) of ``GATE_JS`` for the tab store, the station model and
    the trumpet key store at ``now_ms`` (ms since the epoch): its Python reference (no_update:
    unchanged)."""
    key = trumpet_key((tab_store or {}).get("key"))
    if key is None:
        return "none", no_update, no_update
    if tab_store.get("error"):
        return "error", no_update, no_update       # the tab's next successful load triggers it
    text = data.key_text(key)
    pending = (key_state or {}).get("pending") or {}
    live = bool(pending.get("key")) and now_ms - (pending.get("t") or 0) < data.PENDING_SECONDS * 1000
    if live and pending["key"] == text:
        return "pending", no_update, no_update     # that load is in flight: its answer will land
    if key_state and key_state.get("key") is not None and data.key_text(key_state["key"]) == text and not live:
        return "kept", no_update, no_update        # (not while another key loads: it would overwrite)
    return "load", load_request(key, model), dict(key_state or {}, pending={"key": text, "t": now_ms})


def revisit(req, tab_store, model, key_state, now_ms: float):
    """(status, load store, key store) of ``REVISIT_JS``: ``gate`` when the tab store holds the
    request's key, else "wait" (its Python reference)."""
    if not req or not tab_store or tab_store.get("key") != req.get("key"):
        return "wait", no_update, no_update         # the tab's own load has not landed
    return gate(tab_store, model, key_state, now_ms)


# data.installation_depth in JavaScript (the gates build the load request from the station model)
DEPTH_FN = """function installationDepth(model, scope) {
  var inst = ((model && model.installations) || []).filter(function (i) { return i && i.identifier === scope; })[0];
  var best = null;
  ((inst && inst.sensors) || []).forEach(function (s) {
    if (!s || (s.timeseries || []).indexOf("GroundTemperature") < 0) { return; }
    if (s.relative_z === null || s.relative_z === undefined || s.relative_z === "") { return; }
    var z = Number(s.relative_z);
    if (isNaN(z) || z > 0) { return; }
    if (best === null || -z > best) { best = -z; }
  });
  return best === null ? null : best + 0;
}"""

# data.installation_label in JavaScript
LABEL_FN = """function installationLabel(model, scope) {
  var inst = ((model && model.installations) || []).filter(function (i) { return i && i.identifier === scope; })[0];
  return (inst && (inst.prefix || inst.label)) || scope;
}"""

_GATE_FN = """function trumpetGate(store, model, ks) {
  var dc = window.dash_clientside;
  var tk = store && store.key;
  if (!tk || tk.length < 2 || !tk[1]) { return [dc.no_update, dc.no_update]; }
  if (store.error) { return [dc.no_update, dc.no_update]; }
  var want = [tk[0], tk[1]];
  var key = JSON.stringify(want);
  var now = Date.now();
  var p = (ks && ks.pending) || {};
  var live = !!p.key && now - (p.t || 0) < %d;
  if (live && p.key === key) { return [dc.no_update, dc.no_update]; }
  if (ks && ks.key !== null && ks.key !== undefined && JSON.stringify(ks.key) === key && !live) {
    return [dc.no_update, dc.no_update];
  }
  var fields = %s;
  var devices = ((model && model.devices) || []).map(function (d) {
    var out = {}; fields.forEach(function (f) { out[f] = d[f] === undefined ? null : d[f]; }); return out;
  });
  var load = {key: want, scope: want[0], logger: want[1], station: (model && model.station) || null,
              label: (%s)(model, want[0]), devices: devices, depth_max: (%s)(model, want[0])};
  return [load, Object.assign({}, ks || {}, {pending: {key: key, t: now}})];
}""" % (data.PENDING_SECONDS * 1000, json.dumps(list(DEVICE_FIELDS)), LABEL_FN, DEPTH_FN)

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
    """The installation's first measurement: the earliest first day of the loggers that
    recorded it (``data.installation_loggers`` of ``source``: "scope", "devices"), of the
    ``single`` logger only when one is selected. A logger's first day: its first measurement at
    the installation (its "firsts" entry, ``api_client.station_model``), else its device-wide
    "first" (earlier, if it recorded elsewhere before); a logger with neither is unknown and
    left out ("last" is no first day). None if no logger has a first day."""
    scope = source.get("scope")
    loggers = data.installation_loggers(source)
    if single:
        loggers = [d for d in loggers if d.get("value") == single]
    days = [_day((lg.get("firsts") or {}).get(scope) or lg.get("first")) for lg in loggers]
    days = [d for d in days if d is not None]
    return min(days) if days else None


def trumpet_part(selected: list, hole: str, depth_max: float | None = None, source: str | None = None) -> dict:
    """The part (see the module docstring) of ground temperature ``api_client.Selected`` with
    a DailySeries each; ``hole`` names the borehole in the legend; the depth axis reaches the
    deeper of the data's depths and ``depth_max`` (the installation's, ``v3.plots``); the info
    lines start with ``source`` (``source_text``) and the record's days with data."""
    if not any(len(s.series.time) for s in selected):
        return {"note": texts.TRUMPET_NO_DATA}
    daily = tr.daily_data(selected)
    trumpets = v2_trumpet.all_trumpets(daily)
    years = trumpets["years"]
    if not years:
        return {"note": texts.TRUMPET_NO_DATA}
    depth = common_depth(trumpets["depth_max"], depth_max)
    figures = {mode: {str(y): tr.trumpet_figure(trumpets[mode][str(y)], hole, trumpets["x_range"][mode],
                                                depth).to_plotly_json() for y in years}
               for mode in MODES}
    per_year = lambda f: {mode: {str(y): f(trumpets[mode][str(y)], mode) for y in years}  # noqa: E731
                          for mode in MODES}
    days = daily.days[daily.count.sum(axis=0) > 0]          # the days with any value
    prefix = record_text(source, str(days[0]), str(days[-1]))
    return {"years": years, "default": trumpets["default_year"], "min": years[0], "max": years[-1],
            "marks": year_marks(trumpets), "figures": figures,
            "labels": per_year(lambda t, mode: year_label(t, mode, prefix)), "tables": per_year(year_table),
            "note": None}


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
    return trumpet_part(api_client.ground_temperature(joined.series), scope, req.get("depth_max"),
                        source_text(req, joined.loggers)), result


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
_MODES_JS = (f"  var MODES = {json.dumps(list(MODES))}, DEFAULT_MODE = {json.dumps(DEFAULT_MODE)};\n")

COPY_JS = ("function (tstore, req, drawn, view) {\n"
           "  var dc = window.dash_clientside;\n"
           f"  var LOADING = {json.dumps(texts.CARD_LOADING)};\n"
           + _FRESH_JS + _MODES_JS +
           "  var rev = fresh && tstore.rev ? tstore.rev : null;\n"
           "  if (rev !== null && rev === drawn) {\n"
           "    return [dc.no_update, dc.no_update, dc.no_update, dc.no_update, dc.no_update, dc.no_update,\n"
           "            dc.no_update, dc.no_update];\n"
           "  }\n"
           "  var mode = (view && MODES.indexOf(view.mode) >= 0) ? view.mode : DEFAULT_MODE;\n"
           "  var part = fresh ? (tstore.part || null) : null;\n"
           "  if (!part) {\n"
           "    return [0, 1, {}, null, mode, (req && req.logger) ? LOADING : '', {display: 'none'}, rev];\n"
           "  }\n"
           "  if (!part.figures) { return [0, 1, {}, null, mode, part.note, {display: 'none'}, rev]; }\n"
           "  var kept = view && view.rev === rev && part.years.indexOf(view.year) >= 0;\n"
           "  return [part.min, part.max, part.marks, kept ? view.year : part.default, mode, part.note, {}, rev];\n"
           "}")

DRAW_JS = ("function (year, mode, drawn, tstore, req) {\n"
           "  var dc = window.dash_clientside;\n"
           "  var keep = [dc.no_update, dc.no_update, dc.no_update, dc.no_update];\n"
           + _FRESH_JS + _MODES_JS +
           "  var part = fresh ? tstore.part : null;\n"
           "  if (!part || !part.figures || year === null || year === undefined) { return keep; }\n"
           "  if (MODES.indexOf(mode) < 0) { mode = DEFAULT_MODE; }\n"
           "  var y = String(year);\n"
           "  var fig = (part.figures[mode] || {})[y];\n"
           "  if (!fig) { return keep; }\n"
           "  var label = (part.labels[mode] || {})[y] || '';\n"
           "  var tb = (part.tables[mode] || {})[y] || {title: '', rows: []};\n"
           f"  var table = ({values.TABLE_FN})(tb.title, {json.dumps(TABLE_HEAD)}, tb.rows,\n"
           f"                                  {json.dumps(texts.TRUMPET_TABLE_EMPTY)});\n"
           "  return [fig, label, table, {rev: tstore.rev, year: Number(year), mode: mode}];\n"
           "}")


# ---- the year band in the time series (T3; drawn by gt_timeseries.MARKS_JS) --------------------

_BAND_SHAPE, _BAND_LABEL = tr.year_band(2000)       # the style; x, text and names are set below

# tr.time_band in JavaScript: [shape, label] or null
BAND_FN = """function trumpetBand(year, lo, hi, y0) {
  if (year === null || year === undefined || lo === null || hi === null) { return null; }
  var y = Math.round(Number(year));
  if (isNaN(y)) { return null; }
  var start = y + "-08-01 00:00:00", end = (y + 1) + "-08-01 00:00:00";
  var lastDay = (y + 1) + "-07-31 00:00:00";
  var x0 = start > lo ? start : lo, x1 = hi >= lastDay ? end : (end < hi ? end : hi);
  if (x0 >= x1) { return null; }
  var shape = Object.assign({}, %(shape)s, {x0: x0, x1: x1, y0: y0, name: %(name)s});
  var label = Object.assign({}, %(label)s, {text: y + "\\u2013" + (y + 1), x: (y + 1) + "-02-01",
                                            name: %(label_name)s}, %(inside)s);
  if (x0 !== start || x1 !== end) { label.x = x1; label.xanchor = "right"; }
  return [shape, label];
}""" % {"shape": json.dumps(_BAND_SHAPE), "label": json.dumps(_BAND_LABEL),
        "name": json.dumps(tr.BAND_NAME), "label_name": json.dumps(tr.BAND_LABEL_NAME),
        "inside": json.dumps(tr.BAND_LABEL_INSIDE)}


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
        Output(card_id(NAME, MATCH, "year"), "min"),           # first: inside the tab content
        Output(card_id(NAME, MATCH, "year"), "max"),
        Output(card_id(NAME, MATCH, "year"), "marks"),
        Output(card_id(NAME, MATCH, "year"), "value"),
        Output(card_id(NAME, MATCH, "mode"), "value"),
        Output(card_id(NAME, MATCH, "note"), "children"),
        Output(card_id(NAME, MATCH, "body"), "style"),
        Output(card_id(NAME, MATCH, "drawn"), "data"),
        Input(store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        State(card_id(NAME, MATCH, "drawn"), "data"),
        State(view_id(MATCH), "data"),
    )
    app.clientside_callback(
        DRAW_JS,                # the year and mode shown; the view store remembers them
        Output(card_id(NAME, MATCH, "graph"), "figure"),       # first: inside the tab content
        Output(card_id(NAME, MATCH, "label"), "children"),
        Output(card_id(NAME, MATCH, "table"), "children"),
        Output(view_id(MATCH), "data"),
        Input(card_id(NAME, MATCH, "year"), "value"),
        Input(card_id(NAME, MATCH, "mode"), "value"),
        Input(card_id(NAME, MATCH, "drawn"), "data"),
        State(store_id(MATCH), "data"),
        State(data.request_id(MATCH), "data"),
        prevent_initial_call=True,      # also: not resolved from the stores chunk (view store)
    )
