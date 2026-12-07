"""Tab data loading of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T5), shared by every tab.

One server callback (``load_tab``) loads the data of the active tab, one Full-mode zoom
callback per graph card (``register_zoom``) refetches the visible window; the cards draw from
the tab's store in the browser (clientside callbacks: no request, not even to this server).

The components (dict ids; "scope" is the tab's scope, so ``MATCH`` serves every tab)
-----------------------------------------------------------------------------------

Outside the tab content (``v3.layout.tab_stores``, made anew for each station model; they
outlive a switch of tabs):

    store_id(scope)  {"card": "tab-store", ...}  the tab's data: None, or {"key", "rev" (a new
                     id per load: a card that keeps a user setting, the profile day, redraws
                     only for a new load, not for a pick's patch),
                     "fetch", "mode", "parts": {card name: that card's part}, "error"}
    key_id(scope)    {"card": "tab-key", ...}    small: {"key" (None after an error), "window"
                     (the zoom, for the Daily/Full switch), "loaded_window", "message",
                     "heading", "info", "picks" (the comparison picks, T8, by key:
                     ``stored_picks``), "pending" (a load in flight, see "The gate")}: what
                     the loader needs to decide whether to fetch, and the status to show
                     again on a revisit, without sending the data store up
    load_id(scope)   {"card": "tab-load", ...}   the request the loader loads, set by the
                     gate (below). Outside the tab content on purpose: inside it, each new
                     content made a new loader call (seen in the browser, despite
                     prevent_initial_call), which replaces a load in flight and drops its
                     answer

Inside the tab content (``status(scope, request)``, placed at the top of the content by
``v3.callbacks`` for a tab that has a fetcher, ``v3.tabs.fetcher_of``):

    request_id(scope)        {"card": "tab-request", ...}  dcc.Store: the request (below)
    gate_id(scope)           {"card": "tab-gate", ...}  dcc.Store: what the gate did (below);
                             as an Output inside the content it gives the gate its initial call
    status_id(scope, part)   {"card": "tab-status", "part": "message" | "heading" | "info"}

The request
-----------
``request(...)`` (a dict, JSON) says what the tab needs: {"key": cache_key(scope, logger,
start, end, mode), "fetch": a FETCHERS name, "scope", "station", "label" (the heading's
first part), "logger" (the logger dropdown's value), "start", "end" ("YYYY-MM-DD"), "mode"
("daily" / "full"), "cards": the tab's card names, "devices": the station model's devices
(without their sensors: split_by_logger and join.join need only the logger entries, the
installation /raw their "installations", ``installation_loggers``), "depth_max": the
installation's depth (``installation_depth``: its deepest ground temperature sensor with data,
m, or None; the profile's depth axis reaches it, as the trumpet's, so the two line up,
PLAN_v3-trumpet.md T6), "kind" (the installation's kind) and "dates" (its commissioned_at,
decommissioned_at), "extra": anything a fetcher needs besides (T7: the picked device; T8:
comparison picks)}. The device entries carry the station model's "firsts"/"lasts" (their first
and last measurement per installation): the Full window follows them (below).
An ``extra`` dict with a "key" adds that key as a sixth element of the cache key (the picked
device: another device is another load). ``PREPARE[fetch](model, logger)`` gives the
initial (extra, label) of a fetcher that needs one (``"devices"``: the default device).
``with_extra(req, extra)`` is the request with another extra (and key).
``v3.callbacks.show_tab`` builds the tab content, with the request, whenever the tab, the
station model, the logger, the period or Daily/Full changes. Anything else that changes the
request store's data (the device picker of T7, ``with_extra``) triggers a load too.

The gate (clientside, ``GATE_JS``; ``gate`` is its Python reference)
-------------------------------------------------------------------
Input: the request store; first Output the gate store of the content (so it runs once per
new tab content: its initial call, after
show_tab, which waits for the period picker and the tabs; and whenever the request changes).
State: the key store. It passes the request on to the load store (which triggers the loader)
unless that request is being loaded already: the key store's "pending" names the key of the
load in flight (as ``JSON.stringify`` writes it: ``key_text``) and when it started. A request
with the key store's key passes unmarked (a revisit: the loader restores the status); any
other request passes and marks itself pending; a request whose key is pending (for less
than ``PENDING_SECONDS``, the gunicorn worker timeout) does not pass. Every answer of the loader clears the mark (a whole key store,
or a patch: a revisit, or a request it does not load, ``remembered_device``): a newer call
of the loader for the tab replaces one in flight, whose answer Dash then drops. A load that
never answers (worker killed, network) leaves the mark until it expires.

Why in the browser: switching tabs away and back while the tab loads rebuilds its content,
whose request triggers again. Had it reached the loader, Dash would have dropped the result
of the load in flight (a newer call of the same callback with the same ids replaces an
executing one) and the second call would have refetched everything. Not called at all, the
load in flight lands: its outputs are applied by id, and the new content has the same ids.

The load (``load_tab``, plain function ``load_outputs``)
--------------------------------------------------------
Input: the load store (set by the gate; nothing when it has no request, as when the stores
are made). State: the key store only (the data store is never sent to the server).

- request["key"] == key store's "key": no request; the store stays, the status comes from
  the key store (a revisit of the tab with the same controls).
- else: ``FETCHERS[request["fetch"]](client, req, need_daily)`` -> ``Loaded``, then each card
  module of the tab that has ``store_part(loaded) -> dict`` (JSON) gives its part; the store
  becomes {"key", "parts", ...}, the key store the new key and status. ``need_daily``: some
  card of the tab has ``NEEDS_DAILY = True`` (the profile): in Full mode the fetcher then
  also fetches the daily aggregates of the loaded range (as v2 does for its profile).
- ApiError: the alert (``str(e)``), the heading names the problem; the store gets the key
  with no parts (the cards show their empty state) and the key store key None, so the next
  visit tries again. Any other exception (also while building the status): logged,
  texts.UNEXPECTED, the same outputs.

The output order matters: the first output (the status message) is inside the tab content,
so Dash resolves the MATCH callback to the active tab only (it resolves MATCH callbacks from
their first single output; the stores of the other tabs exist too).

Cards draw from the store in the browser (clientside, ``copy_js``): a card's part is used
only when the store's key equals the request's key (else the store holds another selection's
data and the card shows "loading"). On a revisit the cards' initial clientside calls draw the
stored parts at once.

Fetchers (``FETCHERS``)
-----------------------
``fetch(client, req: Request, need_daily: bool) -> Loaded``. ``"installation"``
(``fetch_installation``): the installation's series, split by logger and joined
(``join.join``: the logger and borehole changes). /daily: ``installation=``, with a single
logger narrowed to it. /raw: never ``installation=`` (it makes the API's /raw slow, see
``Client.installation_raw``): the single logger's v2 request set, or for All loggers one per
logger that recorded the installation (``installation_loggers``) and overlaps the window,
keeping the installation's columns only;
Daily: /daily for the period; Full: /raw for the Full window (below), plus, with ``need_daily``,
/daily for the same days (the profile). T6 (mast tab) uses the same fetcher.

The Full window (PLAN_v3-trumpet.md T9; ``full_window``): not the last year of the chosen
period (v2's ``full_period``) but of the tab's own data in it, so a borehole whose logger
stopped early still shows its data. The data range (``RANGES[fetch](req)``): for an
installation (``installation_range``) the earliest first and latest last measurement there of
the loggers that recorded it (the selected logger only, if one is selected), from the device
entries' "firsts"/"lasts" (fallback: the device's first/last cut to the installation's
commissioning dates); for the Recording devices tab (``device_range``) the picked device's
first/last. Its overlap with the period:

- a year or more: the overlap's last year (fetched and drawn);
- less than a year: only the overlap is fetched, but the x axis spans a year from the
  overlap's first day (left-justified: it reads as past data), not past the period's end
  (then it ends there: for data that runs to the period's end that is v2's window);
- none: no request; the tab's no-data note (TAB_NO_DATA / DEVICE_NO_DATA).

The info line says when the window differs from v2's (``full_note``: texts.FULL_LAST_YEAR,
FULL_SHORT). A zoom kept across the Daily/Full switch: /raw for the part of it inside the
data (``Loaded.bounds``) with the zoom as the x axis, autorange back to the Full window of
the period up to the zoom's end (as v2); a kept zoom with none of the tab's data in it is
dropped (the tab's Full window instead: an empty zoom shows nothing useful). The window only
ever narrows the requests (no extra request). Daily is unchanged (the tabs share the period's
time axis).

The cache key needs no part for the Full window: the window follows from the key's scope,
logger, period and mode and the station model, and a new station model makes new stores
(``v3.layout.tab_stores``), so the same key never stands for another window.

``"devices"`` (``fetch_devices``, Recording devices tab, T7): the device sensors of the picked
device (request["extra"]: ``device_extra``), one filtered request per chunk
(``filtered_daily``/``filtered_raw``: ``station`` + the device's serial/deveui +
``sensor_name__in`` of its device sensors), the same Daily/Full windows as above; no request
(a note: RequestProblem) for no device or a device without device sensors. The default device
(``default_device``): the selected single logger, else the station's device with the latest
measurement. A revisit of the tab after another device was picked (same logger; the period
or Daily/Full may differ): show_tab's request has the default device, so the loader waits
(``remembered_device``: no outputs) and the device card's picker puts the picked device back
into the request, which loads it (none when the key store holds its key).

Each fetcher reads through ``GETTERS[fetch](client, kind, source, lo, hi)`` (kind "raw" /
"daily"; source: "scope", "station", "logger", "extra"), which the Full zoom uses too.

Requests per action (borehole tab, installation fetcher):

- open a tab, Daily: the /daily chunks of the period (``daily_chunk_years``) for that
  installation, once (All loggers included: one installation request set, not one per logger)
- open a tab, Full: /raw for the Full window (at most one year, within the tab's data; none
  without data in the period) without ``installation=`` (one request with
  raw_chunk_years=1 for a single logger; All loggers: one per logger of the installation
  whose period overlaps that year), then /daily (``installation=``) for the same days
  (the profile)
- then, once the tab's load has landed, the trumpet card's own /daily of the installation's
  whole record (v3/cards/trumpet.py: once per logger choice; none for a period, Daily/Full,
  zoom or pick change, nor on a revisit)
- back to a tab with the same controls: none
- Full zoom or pan: /raw for the visible window within the tab's data (as Full: one request
  for a single logger, one per overlapping logger of the installation for All loggers; none
  for a window without the tab's data); Daily zoom: none
- profile day, envelope, trumpet year: none (drawn in the browser)

Full-mode zoom (``register_zoom(app, page, card)``): as v2's zoom (v2.callbacks.zoom): the
graph's relayoutData -> ``zoom(client, relayout, view)`` -> /raw of the installation for the
window (per logger, as the Full load) (cut to the period and to one year, and fetched only
where the tab has data: the view's "bounds"; no request outside them), joined, thinned and
patched into the traces by key, plus the row titles; autorange goes back to the loaded range
(and, for less than a year of data, to the load's one-year x axis: the view's "home_axis").
The card keeps the view (``zoom_view``) in its own store ``card_id(card, scope, "view")``.

Comparison picks (T8, ``v3.cards.compare``; read its docstring for the whole design)
-----------------------------------------------------------------------------------
The picks of a tab ("Compare with…", at most 2 series values of the station model) are kept
in its key store (``"picks"``: {``picks_key(key)``: picks}, the picks drawn for the key store's
key, read with ``stored_picks``; a late pick answer for another key writes under that key and
is ignored), so they survive a switch of tabs and are cleared with the stores on a mast
change. A request of a tab with a comparison card carries ``"compare"``: the
series items the card may compare with ({"value", "label", "fetch"}, already limited to the
selected logger, the card's own series left out; ``request(..., compare=...)``). The loader:

- keeps the key store's picks (``stored_picks``) that are still in the request's ``compare``
  (a logger change drops the others), also after an error; picks made while the tab loads
  (if any: the picker is disabled while the tab has no data drawn) are replaced by the
  load's, and the picker then shows the load's;
- after the tab's own fetch, if there are picks and the tab has data: ``fetch_comparison``,
  one filtered request per picked series per chunk (``Client.filtered_daily``/``filtered_raw``
  with the item's ``fetch``, the selected single logger added), for the same days (Daily) or
  raw window (Full) as the tab's data; joined per logger (``split_by_logger`` + ``join``) as
  the tab's own series; into ``Loaded.comparison`` (failure: ``Loaded.compare_error``, an
  alert; the tab's own data is still drawn; also for a series whose sensor name a filtered
  request cannot carry, ValueError).

A pick change does not go through the loader (no request for the tab's own data): see
``v3.cards.compare``. The Full zoom refetches the picks too: ``fetch_window`` adds one filtered
/raw request per pick (the composed view's ``"compare"``) and ``zoom`` patches their traces.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
import json
import logging
import time
import uuid

import dash_bootstrap_components as dbc
from dash import MATCH, Input, Output, Patch, State, dcc, html, no_update

from v2 import api_client, figures, join
from v2 import callbacks as v2_callbacks
from v2 import texts as v2_texts

from .. import texts
from ..plots import lines, timeseries
from . import card_id

logger = logging.getLogger("nuki.v3")

STORE = "tab-store"
KEY = "tab-key"
REQUEST = "tab-request"
LOAD = "tab-load"
GATE = "tab-gate"
STATUS = "tab-status"
PENDING_SECONDS = 120       # a load in flight older than this is ignored (gunicorn --timeout 120)


def store_id(scope) -> dict:
    return {"card": STORE, "scope": scope}


def key_id(scope) -> dict:
    return {"card": KEY, "scope": scope}


def request_id(scope) -> dict:
    return {"card": REQUEST, "scope": scope}


def load_id(scope) -> dict:
    return {"card": LOAD, "scope": scope}


def gate_id(scope) -> dict:
    return {"card": GATE, "scope": scope}


def status_id(scope, part: str) -> dict:
    return {"card": STATUS, "scope": scope, "part": part}


def cache_key(scope: str, logger_value, start, end, mode) -> list:
    """The key of a tab store's data: what was loaded (scope, logger, period, Daily/Full)."""
    return [scope, logger_value, start, end, mode]


def same_but_mode(a, b) -> bool:
    """Two keys that differ at most in Daily/Full (the switch keeps a zoom)."""
    return bool(a) and bool(b) and list(a[:4]) == list(b[:4]) and list(a[5:]) == list(b[5:])


# ---- the request (built by v3.callbacks.show_tab) -------------------------------------------------

def _device_entry(d: dict) -> dict:
    return {k: d.get(k) for k in ("id", "value", "label", "display_name", "station", "first", "last",
                                  "installations", "firsts", "lasts")}


def installation_label(model, scope) -> str:
    """The label of installation ``scope`` in the station model, as the tab's request has it
    (``v3.callbacks.show_tab``: its "prefix", e.g. "Borehole SIS2024-03", else its "label",
    else ``scope``). ``LABEL_FN`` (v3/cards/trumpet.py) is its browser twin."""
    inst = next((i for i in (model or {}).get("installations") or [] if i.get("identifier") == scope), None)
    return (inst or {}).get("prefix") or (inst or {}).get("label") or scope


def _installation(model, scope) -> dict:
    return next((i for i in (model or {}).get("installations") or [] if i.get("identifier") == scope), None) or {}


def installation_depth(model, scope) -> float | None:
    """The depth (m, positive down) of the deepest ground temperature sensor of installation
    ``scope`` in the station model (``api_client.station_model``: its "sensors" with a
    "GroundTemperature" series with data and ``relative_z`` <= 0, the series
    ``api_client.ground_temperature`` draws), whatever logger recorded it; None without one.
    The profile and the trumpet draw their depth axes at least this deep (``v3.plots``), so a
    depth sits at the same height in both, for every logger choice and period.
    ``DEPTH_FN`` (v3/cards/trumpet.py) is its browser twin."""
    inst = next((i for i in (model or {}).get("installations") or [] if i.get("identifier") == scope), None)
    depths = []
    for s in (inst or {}).get("sensors") or []:
        z = s.get("relative_z")
        if "GroundTemperature" not in (s.get("timeseries") or []) or z is None:
            continue
        try:
            z = float(z)
        except (TypeError, ValueError):
            continue
        if z <= 0:
            depths.append(-z + 0.0)     # + 0.0: no -0.0 (JSON "-0.0"; JS writes 0)
    return max(depths) if depths else None


def request(model: dict, scope: str, logger_value, start, end, mode, cards, fetch: str,
            label: str | None = None, extra=None, compare=None) -> dict:
    """The request of a tab (see the module docstring); ``compare``: the comparison items of
    the tab's comparison card (``v3.cards.compare.request_items``), None without one."""
    mode = "full" if mode == "full" else "daily"
    if extra is None and fetch in PREPARE:
        extra, own_label = PREPARE[fetch](model, logger_value)
        label = own_label or label
    inst = _installation(model, scope)
    req = {"key": cache_key(scope, logger_value, start, end, mode), "fetch": fetch, "scope": scope,
           "station": (model or {}).get("station"), "label": label or scope, "logger": logger_value,
           "start": start, "end": end, "mode": mode, "cards": list(cards),
           "devices": [_device_entry(d) for d in (model or {}).get("devices") or []],
           "depth_max": installation_depth(model, scope), "extra": None,
           "kind": inst.get("kind"), "dates": [inst.get("commissioned_at"), inst.get("decommissioned_at")]}
    if compare is not None:
        req["compare"] = list(compare)
    return with_extra(req, extra)


def with_extra(req: dict, extra) -> dict:
    """The request ``req`` with ``extra`` (its "key", if any, is the sixth element of the key)."""
    key = list(req["key"][:5])
    if isinstance(extra, dict) and "key" in extra:
        key.append(extra["key"])
    return dict(req, key=key, extra=extra)


# ---- the Recording devices tab (fetcher "devices", T7) ------------------------------------------

def default_device(model, logger_value) -> str | None:
    """The device shown first: the selected single logger (if a device of the station), else
    the device with the latest last measurement; None without devices."""
    devices = (model or {}).get("devices") or []
    values = [d["value"] for d in devices]
    if logger_value in values:
        return logger_value
    if not devices:
        return None
    return max(devices, key=lambda d: (d.get("last") or "", d.get("first") or ""))["value"]


def device_extra(model, device_value, default: bool = False) -> dict:
    """The request's extra of a device: {"key" and "device" the logger value, "sensor_names"
    of its device sensors with data (station_model) that a filtered request can carry
    (``api_client.filterable``), "default" picked by default_device}."""
    device = next((d for d in (model or {}).get("devices") or [] if d.get("value") == device_value), None)
    names = [s["name"] for s in (device or {}).get("sensors") or []
             if api_client.filterable(s.get("name")) and s.get("timeseries")]
    return {"key": device_value, "device": device_value, "sensor_names": list(dict.fromkeys(names)),
            "default": default}


def _prepare_devices(model, logger_value):
    return device_extra(model, default_device(model, logger_value), default=True), texts.TAB_DEVICES


def remembered_device(req, key_state) -> str | None:
    """The device to show instead of the request's default one: the key store's device, when
    it holds a load of this tab with the same logger and another device of the station (a
    revisit after a pick; see the module docstring). None otherwise."""
    extra = (req or {}).get("extra")
    old = (key_state or {}).get("key")
    if not (isinstance(extra, dict) and extra.get("default")) or not old or len(old) < 6:
        return None
    new = req.get("key") or []
    if list(old[:2]) != list(new[:2]) or old[5] == extra.get("device"):
        return None
    return old[5] if old[5] in [d.get("value") for d in req.get("devices") or []] else None


PREPARE = {"devices": _prepare_devices}


def status(scope: str, req: dict):
    """The request store and the status (alert, heading, info line) at the top of a tab."""
    return html.Div([
        dcc.Store(id=request_id(scope), data=req),
        dcc.Store(id=gate_id(scope)),          # what the gate did ("load", "pending", ...)
        dcc.Loading([html.Div(id=status_id(scope, "message")),
                     html.H3(id=status_id(scope, "heading"), className="nuki-heading nuki-v3-heading"),
                     html.Div(id=status_id(scope, "info"), className="nuki-info")],
                    type="dot", delay_show=200, overlay_style={"visibility": "visible"}),
    ], className="nuki-v3-tab-status mb-2")


# ---- what a fetcher gets and gives --------------------------------------------------------------

@dataclasses.dataclass(frozen=True)
class Request:
    """A parsed request: dates as dt.date, ``logger`` None for All loggers, ``window`` the
    zoom (lo, hi) UTC datetimes to keep across the Daily/Full switch (from the key store)."""
    data: dict
    scope: str
    station: str | None
    label: str
    logger_value: str | None
    logger: str | None
    start: dt.date
    end: dt.date
    mode: str
    cards: list
    devices: list
    window: tuple | None = None

    @property
    def model(self) -> dict:
        """What split_by_logger needs of the station model."""
        return {"station": self.station, "devices": self.devices}

    @property
    def extra(self):
        return self.data.get("extra")


@dataclasses.dataclass
class Loaded:
    """What a fetcher loaded, for the cards' ``store_part``:

    req          the Request
    mode         "daily" / "full"
    series       joined series (join key -> DailySeries / RawSeries) of the shown data
    changes      the logger changes (join.Joined.changes)
    loggers      the loggers with data (catalogue entries), in order
    shown        (lo, hi) UTC datetimes drawn (Full: the raw window; Daily: the days)
    home         (lo, hi) what autorange goes back to (Full: the raw window it loads)
    period       (lo, hi) the selected period (a zoom stays inside it)
    window       the zoom kept across the switch (lo, hi) or None
    note         a note for the info line (the one-year limit, the window moved to the
                 tab's data: ``full_note``) or None
    axis         Full: (lo, hi) the x range of the figure (``full_window``: a year for
                 less than a year of data; a kept zoom: the zoom), None: ``shown``
    home_axis    Full: (lo, hi) the x range autorange goes back to, None: ``home``
    bounds       Full: (lo, hi) the tab's data within the period (``full_window``'s
                 overlap; a zoom fetches only inside it), None: the period
    parts        [(prefix or None, DailyResult/RawResult)] for the info line
    daily        joined daily series (Daily: = series; Full: the extra /daily, if fetched) or None
    daily_range  (first, last) dt.date of ``daily``
    daily_error  the page text of a failed extra /daily, else None
    revision     the figures' uirevision
    picks        the comparison picks of this load (values of request["compare"])
    comparison   [api_client.Selected] of the comparison row (T8), one per pick with data
    compare_error  the page text of a failed comparison fetch, else None
    """
    req: Request
    mode: str
    series: dict
    changes: list
    loggers: list
    shown: tuple
    home: tuple
    period: tuple
    window: tuple | None = None
    note: str | None = None
    parts: list = dataclasses.field(default_factory=list)
    daily: dict | None = None
    daily_range: tuple | None = None
    daily_error: str | None = None
    revision: str = ""
    picks: list = dataclasses.field(default_factory=list)
    comparison: list = dataclasses.field(default_factory=list)
    compare_error: str | None = None
    axis: tuple | None = None
    home_axis: tuple | None = None
    bounds: tuple | None = None

    @property
    def figure_mode(self) -> str:
        """The v2.figures mode: "raw" (Full) or "daily"."""
        return "raw" if self.mode == "full" else "daily"


class RequestProblem(Exception):
    """A request that cannot be loaded as it is (no logger, no period, ...): str(e) is the
    alert text, ``color`` its colour."""

    def __init__(self, message: str, color: str = "warning"):
        super().__init__(message)
        self.color = color


def parse_request(req: dict, key_state: dict | None) -> Request:
    """The Request of a request store's data; RequestProblem if it cannot be loaded."""
    if not req or not req.get("logger"):
        raise RequestProblem(v2_texts.CHOOSE_FIRST)
    start, end = v2_callbacks._date(req.get("start")), v2_callbacks._date(req.get("end"))
    if start is None or end is None:
        raise RequestProblem(v2_texts.CHOOSE_PERIOD)
    if start > end:
        raise RequestProblem(v2_texts.PERIOD_REVERSED)
    logger_value = req["logger"]
    single = None if v2_callbacks.is_all(logger_value) else logger_value
    window = None
    if key_state and key_state.get("window") and same_but_mode(key_state.get("key"), req.get("key")):
        lo, hi = (v2_callbacks.parse_time(t) for t in key_state["window"])
        if lo is not None and hi is not None and lo < hi:
            window = (lo, hi)
    return Request(data=req, scope=req["scope"], station=req.get("station"), label=req.get("label") or req["scope"],
                   logger_value=logger_value, logger=single, start=start, end=end,
                   mode="full" if req.get("mode") == "full" else "daily", cards=list(req.get("cards") or []),
                   devices=list(req.get("devices") or []), window=window)


def _joined(result, req: Request):
    return join.join(api_client.split_by_logger(result.series, req.model))


def installation_loggers(source: dict) -> list:
    """The device entries of a source (a request's ``_source`` or a zoom view) that recorded
    its installation (the station model's device "installations"); all of them if no entry
    carries "installations" (a request built before that field existed)."""
    devices = [d for d in source.get("devices") or [] if isinstance(d, dict)]
    if not any("installations" in d for d in devices):
        return devices
    return [d for d in devices if source["scope"] in (d.get("installations") or [])]


def _get_installation(client, kind: str, source: dict, lo, hi):
    """/daily of an installation (``installation=``, narrowed to a single logger), or its
    /raw: the single logger's v2 request set, or one per logger of the installation that
    overlaps lo..hi, without ``installation=`` (``Client.installation_raw``)."""
    if kind == "raw":
        return client.installation_raw(source["scope"], lo, hi, logger_value=source.get("logger"),
                                       loggers=installation_loggers(source))
    return client.installation_daily(source["scope"], lo, hi, logger_value=source.get("logger"))


def _get_device(client, kind: str, source: dict, lo, hi):
    """/raw or /daily of a device's device sensors: one filtered request per chunk."""
    extra = source.get("extra") or {}
    get = client.filtered_raw if kind == "raw" else client.filtered_daily
    return get(source.get("station"), lo, hi, sensor_names=extra.get("sensor_names"), logger=extra.get("device"))


GETTERS = {"installation": _get_installation, "devices": _get_device}


def _source(req: Request) -> dict:
    return {"scope": req.scope, "station": req.station, "logger": req.logger, "extra": req.extra,
            "devices": req.devices}


# ---- the tab's data range and the Full window (PLAN_v3-trumpet.md T9) ---------------------------

def _day(value) -> dt.date | None:
    """The UTC day of an API time ("YYYY-MM-DDTHH:MM:SSZ") or date, None if unset or invalid."""
    try:
        return dt.date.fromisoformat(str(value)[:10]) if value else None
    except ValueError:
        return None


def _later(*days):
    days = [d for d in days if d is not None]
    return max(days) if days else None


def _earlier(*days):
    days = [d for d in days if d is not None]
    return min(days) if days else None


def installation_range(req: Request):
    """(first, last) dt.date of the installation's data for the request's logger choice: over
    the loggers that recorded it (``installation_loggers``; the selected single logger only),
    the earliest first and the latest last measurement there (the devices' "firsts"/"lasts",
    ``api_client.station_model``). A logger without those times: its device-wide first/last,
    cut to the installation's commissioning/decommissioning dates (request "dates"); a bound
    still unknown for some logger is None (unbounded). None: no logger recorded the
    installation (no data at all). (None, None) for a request whose devices carry no
    "installations" (nothing known)."""
    if not any(isinstance(d, dict) and "installations" in d for d in req.devices):
        return None, None
    loggers = installation_loggers(_source(req))
    if req.logger:
        loggers = [d for d in loggers if d.get("value") == req.logger]
    if not loggers:
        return None
    commissioned, decommissioned = (_day(v) for v in (list(req.data.get("dates") or []) + [None, None])[:2])
    firsts = [_day((lg.get("firsts") or {}).get(req.scope)) or _later(_day(lg.get("first")), commissioned)
              for lg in loggers]
    lasts = [_day((lg.get("lasts") or {}).get(req.scope)) or _earlier(_day(lg.get("last")), decommissioned)
             for lg in loggers]
    return (None if None in firsts else min(firsts)), (None if None in lasts else max(lasts))


def device_range(req: Request):
    """(first, last) dt.date of the picked device's measurements (its "first"/"last"), a bound
    None if unknown; (None, None) for a device the request does not list."""
    extra = req.extra if isinstance(req.extra, dict) else {}
    device = next((d for d in req.devices if d.get("value") == extra.get("device")), None) or {}
    return _day(device.get("first")), _day(device.get("last"))


def _year_after(day: dt.date) -> dt.date:
    try:
        return day.replace(year=day.year + 1)
    except ValueError:      # 29 February -> 1 March
        return day.replace(year=day.year + 1, month=3, day=1)


@dataclasses.dataclass(frozen=True)
class FullWindow:
    """The days of a Full load (``full_window``): ``first``..``last`` fetched, ``axis`` (first,
    last) the days the x axis spans, ``limited`` v2's one-year cut applied, ``adjusted`` None
    (v2's window: the last year of the chosen period), "last_year" (the last year of the data
    in the period) or "short" (less than a year of data in the period)."""
    first: dt.date
    last: dt.date
    axis: tuple
    limited: bool
    adjusted: str | None


def full_window(start: dt.date, end: dt.date, data_range) -> FullWindow | None:
    """The Full window of the period start..end for a tab whose data spans ``data_range``
    ((first, last) dt.date, a bound None: unbounded; None: no data), or None when the two do
    not overlap (no request). The overlap of the period with the data:

    - a year or more: its last year (v2's ``full_period`` on the overlap); the axis the same;
    - less: the whole overlap, on an axis one year long from the overlap's first day
      (the data left-justified: it reads as past data), but not past the period's end (the
      axis then ends there and starts a year before, at the earliest at the period's start;
      for an overlap that runs to the period's end this is v2's window).

    ``adjusted`` names the case when the days or the axis differ from v2's window."""
    if data_range is None:
        return None
    lo, hi = _later(start, data_range[0]), _earlier(end, data_range[1])
    if lo > hi:
        return None
    v2_first, v2_last, _ = v2_callbacks.full_period(start, end)
    year_end = _year_after(lo) - dt.timedelta(days=1)
    if hi >= year_end:
        first, last, limited = v2_callbacks.full_period(lo, hi)
        axis, kind = (first, last), "last_year"
    else:
        first, last, limited = lo, hi, False
        axis_end = min(year_end, end)
        # min: from 29 February the year back from axis_end starts on 1 March
        axis, kind = (min(lo, v2_callbacks.full_period(start, axis_end)[0]), axis_end), "short"
    if (first, last) == (v2_first, v2_last) and tuple(axis) == (v2_first, v2_last):
        kind = None
    return FullWindow(first, last, tuple(axis), limited, kind)


def full_note(req: Request, window: FullWindow) -> str | None:
    """The info line's note of a Full window: texts.FULL_LAST_YEAR / FULL_SHORT when the
    window follows the tab's data, v2's INFO_FULL_LIMIT when only cut to a year, else None."""
    if window.adjusted:
        kind = "devices" if req.data.get("fetch") == "devices" else req.data.get("kind")
        text = texts.FULL_LAST_YEAR if window.adjusted == "last_year" else texts.FULL_SHORT
        return text.format(place=texts.FULL_PLACES.get(kind, texts.FULL_PLACE_OTHER),
                           start=window.first.isoformat(), end=window.last.isoformat())
    return v2_texts.INFO_FULL_LIMIT if window.limited else None


RANGES = {"installation": installation_range, "devices": device_range}


def fetch_installation(client, req: Request, need_daily: bool) -> Loaded:
    """The ``"installation"`` fetcher (see the module docstring). Raises ApiError (not for the
    extra /daily of Full mode: its error goes into ``daily_error``)."""
    return _load(client, req, need_daily, "installation")


def device_name(req: Request, value) -> str:
    """The short label of a device of the request (its logger value if unknown)."""
    device = next((d for d in req.devices if d.get("value") == value), None)
    return join.short_label(device) if device else str(value)


def fetch_devices(client, req: Request, need_daily: bool) -> Loaded:
    """The ``"devices"`` fetcher (see the module docstring). Raises RequestProblem (no device,
    no device sensors or none a filtered request can carry: no request) and ApiError."""
    extra = req.extra if isinstance(req.extra, dict) else {}
    if not extra.get("device"):
        raise RequestProblem(texts.DEVICES_NONE, "info")
    if not extra.get("sensor_names"):
        raise RequestProblem(texts.DEVICE_NO_SENSORS.format(device=device_name(req, extra["device"])), "info")
    try:        # the filter is checked before any request (a sensor name with a comma)
        api_client.filtered_params(req.station, extra["sensor_names"], logger_value=extra["device"])
    except ValueError as e:
        logger.warning("v3 devices %s: %s", extra["device"], e)
        raise RequestProblem(texts.DEVICE_NO_SENSORS.format(device=device_name(req, extra["device"])),
                             "info") from e
    return _load(client, req, need_daily, "devices")


def _load(client, req: Request, need_daily: bool, fetch: str) -> Loaded:
    """The Daily/Full load of a request through ``GETTERS[fetch]``."""
    get = GETTERS[fetch]
    source = _source(req)
    start, end = req.start, req.end
    period = v2_callbacks.day_bounds(start, end)
    revision = uuid.uuid4().hex[:8]
    if req.mode == "full":
        data_range = RANGES[fetch](req)
        win = full_window(start, end, data_range)
        if win is None:             # no data of the tab in the period: no request
            return Loaded(req=req, mode="full", series={}, changes=[], loggers=[], shown=period, home=period,
                          period=period, revision=revision)
        bounds = v2_callbacks.day_bounds(_later(start, data_range[0]), _earlier(end, data_range[1]))
        zoomed = v2_callbacks.zoomed_full(req.window, start, end) if req.window else None
        fetched = v2_callbacks.clip_window(zoomed[0], bounds) if zoomed else None
        if fetched:                 # the switch keeps the zoom: raw for the window (with data) only
            back = full_window(start, zoomed[0][1].date(), data_range) or win   # as v2: up to the zoom's end
            shown, axis = fetched, zoomed[0]
            home, home_axis = v2_callbacks.day_bounds(back.first, back.last), v2_callbacks.day_bounds(*back.axis)
            note = v2_texts.INFO_ZOOM_LIMIT if zoomed[2] else None
        else:                       # no zoom, or one outside the tab's data: the tab's Full window
            zoomed = None
            shown = home = v2_callbacks.day_bounds(win.first, win.last)
            axis = home_axis = v2_callbacks.day_bounds(*win.axis)
            note = full_note(req, win)
        raw = get(client, "raw", source, *shown)
        joined = _joined(raw, req)
        loaded = Loaded(req=req, mode="full", series=joined.series, changes=joined.changes, loggers=joined.loggers,
                        shown=shown, home=home, period=period, window=axis if zoomed else None, note=note,
                        parts=[(v2_texts.INFO_KIND_RAW, raw)], revision=revision,
                        axis=axis, home_axis=home_axis, bounds=bounds)
        if need_daily:
            days = (home[0].date(), home[1].date())
            try:
                daily = get(client, "daily", source, *days)
                loaded.daily = _joined(daily, req).series
                loaded.daily_range = days
                loaded.parts.append((texts.INFO_KIND_DAILY, daily))
            except api_client.ApiError as e:        # the client logged it
                loaded.daily_error = str(e)
        return loaded
    window = v2_callbacks.clip_window(req.window, period) if req.window else None
    daily = get(client, "daily", source, start, end)
    joined = _joined(daily, req)
    return Loaded(req=req, mode="daily", series=joined.series, changes=joined.changes, loggers=joined.loggers,
                  shown=period, home=period, period=period, window=window, parts=[(None, daily)],
                  daily=joined.series, daily_range=(start, end), revision=revision)


FETCHERS = {"installation": fetch_installation, "devices": fetch_devices}


# ---- comparison picks (T8) ------------------------------------------------------------------------

COMPARE_KEY_PREFIX = "compare:"     # trace key of a pick's series: "compare:<item value>"


def compare_items(req: dict | None) -> dict:
    """value -> item of the request's comparison items (empty without a comparison card)."""
    return {it["value"]: it for it in (req or {}).get("compare") or [] if it.get("value")}


def kept_picks(picks, req: dict | None) -> list:
    """The picks (at most timeseries.MAX_COMPARE, no repeats) still offered by the request."""
    offered = compare_items(req)
    out = []
    for p in picks or []:
        if p in offered and p not in out:
            out.append(p)
    return out[:timeseries.MAX_COMPARE]


def picks_key(key) -> str:
    """The key store's "picks" entry of a tab store key (None after an error)."""
    return json.dumps(key, separators=(",", ":"))


def stored_picks(key_state: dict | None) -> list:
    """The picks of the key store for its own key (see the module docstring), [] without."""
    picks = (key_state or {}).get("picks")
    if isinstance(picks, dict):
        return list(picks.get(picks_key((key_state or {}).get("key"))) or [])
    return list(picks or [])


def _pick_fetch(item: dict, logger_value) -> dict:
    """The keyword arguments of Client.filtered_daily/raw of a comparison item: the item's
    ``fetch``, narrowed to the selected single logger (``logger_value``, None: All loggers)."""
    fetch = dict(item.get("fetch") or {})
    if logger_value:
        fetch["logger"] = logger_value
    return fetch


def compare_key(value: str) -> str:
    return COMPARE_KEY_PREFIX + value


def fetch_comparison(client, items: list, kind: str, lo, hi, logger_value, model: dict):
    """([api_client.Selected], [(info prefix, result)]) of comparison items: one filtered
    request set per item (``filtered_raw``/``filtered_daily`` of ``kind`` "raw"/"daily",
    lo..hi), joined per logger as the tab's own series (``model``: what split_by_logger needs),
    converted as the line panels convert (pressure in kPa), labelled with the item's label and
    keyed ``compare_key(value)``. An item without data gives no Selected. Raises ApiError."""
    selected, parts = [], []
    for item in items:
        get = client.filtered_raw if kind == "raw" else client.filtered_daily
        result = get(start=lo, end=hi, **_pick_fetch(item, logger_value))
        parts.append((texts.INFO_KIND_COMPARE.format(label=item.get("label") or item["value"]), result))
        joined = join.join(api_client.split_by_logger(result.series, model))
        found = [sel for panel in lines.panels(joined.series) for sel in panel.items if len(sel.series.time)]
        if not found:
            continue
        if len(found) > 1:
            logger.info("comparison %s: %d series, the first one drawn", item["value"], len(found))
        sel = found[0]
        selected.append(api_client.Selected(compare_key(item["value"]), item.get("label") or item["value"],
                                            sel.unit, sel.series))
    return selected, parts


def load_comparison(client, loaded: Loaded, picks: list) -> None:
    """Fills ``loaded.picks``, ``comparison`` (and ``parts``) for the picks, through
    ``fetch_comparison`` for the load's days (Daily) or raw window (Full); no request
    without picks or without data of the tab's own. An ApiError (or a ValueError: a sensor
    name a filtered request cannot carry) goes into ``loaded.compare_error``."""
    req = loaded.req
    loaded.picks = list(picks)
    if not picks or not loaded.series:
        return
    offered = compare_items(req.data)
    items = [offered[p] for p in picks]
    if loaded.mode == "full":
        kind, lo, hi = "raw", *loaded.shown
    else:
        kind, lo, hi = "daily", req.start, req.end
    try:
        loaded.comparison, parts = fetch_comparison(client, items, kind, lo, hi, req.logger, req.model)
        loaded.parts.extend(parts)
    except api_client.ApiError as e:        # the client logged it
        loaded.compare_error = str(e)
    except ValueError as e:                 # api_client.filtered_params: no request made
        logger.warning("v3 comparison %s: %s", picks, e)
        loaded.compare_error = texts.FILTER_UNSUPPORTED


# ---- texts of the status ------------------------------------------------------------------------

def _alert(text: str, color: str):
    return dbc.Alert(text, color=color, className="nuki-alert mb-3", dismissable=False)


def who(req: Request, loggers=None) -> str:
    """The logger part of the heading: the single logger's name, or "All loggers: <names>"
    (``loggers``: those with data; None: every device of the station); the picked device's
    name on the Recording devices tab."""
    picked = req.extra.get("device") if isinstance(req.extra, dict) else None
    if picked or req.logger:
        return device_name(req, picked or req.logger)
    names = [join.short_label(d) for d in (loggers if loggers is not None else req.devices)]
    return v2_texts.HEADING_ALL.format(loggers="; ".join(names) or v2_texts.INFO_NO_LOGGER)


def what(req: Request, loggers=None, mode=None) -> str:
    """The heading without the period: installation · logger(s) · Daily means / Full resolution."""
    mode = mode or req.mode
    return v2_texts.HEADING_SEP.join([req.label, who(req, loggers),
                                      v2_texts.HEADING_FULL if mode == "full" else v2_texts.HEADING_DAILY])


def info_what(loaded: Loaded, bin_seconds=None) -> str:
    if loaded.mode == "full":
        return v2_callbacks._full_what(*loaded.shown, bin_seconds, zoomed=loaded.window is not None)
    return v2_callbacks._daily_what(loaded.req.start, loaded.req.end, loaded.window)


def _iso(pair):
    return [t.isoformat() for t in pair] if pair else None


# ---- the load -----------------------------------------------------------------------------------

def card_parts(loaded: Loaded, modules) -> dict:
    """{card name: store_part(loaded)} of the card modules that have one."""
    return {m.NAME: m.store_part(loaded) for m in modules if hasattr(m, "store_part")}


def load_outputs(client, req: dict | None, key_state: dict | None, card_of):
    """(message, heading, info, store data, key store data) of the loader (see the module
    docstring); ``card_of(name)`` gives the card module of a card name (v3.tabs.card)."""
    if req and key_state and key_state.get("key") is not None and key_state["key"] == req.get("key"):
        restore = Patch()           # a revisit: the zoom is the loaded one again
        restore["window"] = key_state.get("loaded_window")
        restore["pending"] = None   # a load this call replaced (Dash drops its answer) is over
        return (key_state.get("message"), key_state.get("heading"), key_state.get("info"),
                no_update, restore)
    if remembered_device(req, key_state):       # the device card's picker changes the request
        unmark = Patch()        # this request is not loaded: not pending (see "The gate")
        unmark["pending"] = None
        return no_update, no_update, no_update, no_update, unmark
    key = (req or {}).get("key")
    picks = kept_picks(stored_picks(key_state), req)
    try:
        r = parse_request(req, key_state)
    except RequestProblem as e:
        return (_alert(str(e), e.color), None, None, {"key": key, "rev": _rev(), "parts": {}},
                {"key": None, "picks": {picks_key(None): picks}})
    modules = [card_of(name) for name in r.cards]
    t0 = time.perf_counter()
    try:
        fetch = FETCHERS[req.get("fetch") or "installation"]
        loaded = fetch(client, r, any(getattr(m, "NEEDS_DAILY", False) for m in modules))
        load_comparison(client, loaded, picks)
        parts = card_parts(loaded, modules)
        return _loaded_outputs(r, req, key, loaded, parts, t0)
    except RequestProblem as e:             # nothing to load (no request made): a note
        message = _alert(str(e), e.color)
        heading = v2_callbacks.heading(what(r), r.start, r.end, v2_texts.HEADING_NO_DATA)
        return (message, heading, None, {"key": key, "rev": _rev(), "fetch": req.get("fetch"), "parts": {}},
                {"key": key, "window": None, "loaded_window": None, "message": message, "heading": heading,
                 "info": None, "picks": {picks_key(key): picks}})
    except api_client.ApiError as e:        # the client logged it
        return failed(r, str(e), str(e), key, picks)
    except Exception:       # a bug or an unexpected payload: message, log, page stays usable
        logger.exception("v3 load %s %s %s..%s (%s) failed", r.scope, r.logger_value, r.start, r.end, r.mode)
        return failed(r, v2_texts.UNEXPECTED, v2_texts.UNEXPECTED, key, picks)


def _rev() -> str:
    return uuid.uuid4().hex[:8]


def _loaded_outputs(r: Request, req: dict, key, loaded: Loaded, parts: dict, t0: float):
    """The loader's outputs of a load (``load_outputs``)."""
    bins = [p.get("bin_seconds") for p in parts.values() if isinstance(p, dict) and p.get("bin_seconds")]
    title = what(r, loaded.loggers if r.logger is None else None)
    times = loaded.mode == "full" and loaded.window is not None
    lo, hi = (loaded.shown if loaded.mode == "full" else (r.start, r.end))
    names = None if r.logger else [join.short_label(lg) for lg in loaded.loggers]
    info = v2_callbacks.info_parts(info_what(loaded, max(bins) if bins else None), loaded.parts, loaded.note, names)
    message = None
    if not loaded.series:
        no_data = texts.DEVICE_NO_DATA if req.get("fetch") == "devices" else texts.TAB_NO_DATA
        message = _alert(no_data.format(start=r.start.isoformat(), end=r.end.isoformat(), device=who(r)), "info")
        heading = v2_callbacks.heading(title, lo, hi, v2_texts.HEADING_NO_DATA, times=times)
    else:
        heading = v2_callbacks.heading(title, lo, hi, times=times)
    if loaded.compare_error:
        message = [message, _alert(texts.COMPARE_ERROR.format(reason=loaded.compare_error), "danger")]
    n_requests = sum(len(res.requests) for _, res in loaded.parts)
    logger.info("v3 load %s %s %s %s..%s: %d request(s), API %.2f s, %d bytes, %.2f s", r.scope,
                r.logger_value, loaded.mode, r.start, r.end, n_requests,
                sum(res.wall_seconds for _, res in loaded.parts), sum(res.bytes for _, res in loaded.parts),
                time.perf_counter() - t0)
    store = {"key": key, "rev": loaded.revision or _rev(), "fetch": req.get("fetch"), "mode": loaded.mode,
             "parts": parts}
    window = _iso(loaded.window)
    key_data = {"key": key, "window": window, "loaded_window": window,
                "message": message, "heading": heading, "info": info, "picks": {picks_key(key): loaded.picks}}
    return message, heading, info, store, key_data


def failed(r: Request, message: str, reason: str, key, picks=()):
    """The loader's outputs when nothing could be loaded (the picks are kept)."""
    heading = v2_callbacks.heading(what(r), r.start, r.end, v2_texts.HEADING_FAILED.format(reason=reason))
    return (_alert(message, "danger"), heading, None, {"key": key, "rev": _rev(), "parts": {}, "error": message},
            {"key": None, "picks": {picks_key(None): list(picks)}})


# ---- the gate (clientside; see the module docstring) --------------------------------------------

def key_text(key) -> str:
    """A key as the gates' JavaScript writes it (``JSON.stringify``: no spaces, no escapes of
    non-ASCII): the "pending" mark's key, so the Python references compare as the browser does."""
    return json.dumps(key, separators=(",", ":"), ensure_ascii=False)


def gate(req, key_state, now_ms: float):
    """(load store data, key store data) of the gate for ``req`` and the key store at
    ``now_ms`` (ms since the epoch): the Python reference of ``GATE_JS`` (no_update: unchanged)."""
    if not req:
        return req, no_update
    key = key_text(req.get("key"))
    if key_state and key_state.get("key") is not None and key_text(key_state["key"]) == key:
        return req, no_update           # a revisit: the loader restores the status
    pending = (key_state or {}).get("pending") or {}
    if pending.get("key") == key and now_ms - (pending.get("t") or 0) < PENDING_SECONDS * 1000:
        return no_update, no_update     # that load is in flight: its answer will land
    return req, dict(key_state or {}, pending={"key": key, "t": now_ms})


GATE_JS = """function (req, ks) {
  var dc = window.dash_clientside;
  if (!req) { return ['none', req, dc.no_update]; }
  var key = JSON.stringify(req.key);
  if (ks && ks.key !== null && ks.key !== undefined && JSON.stringify(ks.key) === key) {
    return ['revisit', req, dc.no_update];
  }
  var now = Date.now();
  var p = (ks && ks.pending) || {};
  if (p.key === key && now - (p.t || 0) < %d) { return ['pending', dc.no_update, dc.no_update]; }
  return ['load', req, Object.assign({}, ks || {}, {pending: {key: key, t: now}})];
}""" % (PENDING_SECONDS * 1000)


def register(app, page, card_of):
    """Register the gate and the loader on the v3 Dash instance (once; ``card_of``:
    v3.tabs.card)."""
    app.clientside_callback(
        GATE_JS,
        # first: inside the tab content, so each new content makes its initial call (Dash
        # makes initial calls for the Outputs of a new layout chunk, not for its Inputs)
        Output(gate_id(MATCH), "data"),
        Output(load_id(MATCH), "data"),
        Output(key_id(MATCH), "data", allow_duplicate=True),
        Input(request_id(MATCH), "data"),
        State(key_id(MATCH), "data"),
        prevent_initial_call="initial_duplicate",
    )

    @app.callback(
        Output(status_id(MATCH, "message"), "children"),     # first: inside the tab content
        Output(status_id(MATCH, "heading"), "children"),
        Output(status_id(MATCH, "info"), "children"),
        Output(store_id(MATCH), "data"),
        Output(key_id(MATCH), "data"),
        Input(load_id(MATCH), "data"),
        State(key_id(MATCH), "data"),
        prevent_initial_call=True,
    )
    def load_tab(req, key_state):
        if req is None:         # the load store was made (a new station): nothing to load yet
            return (no_update,) * 5
        return load_outputs(page.client, req, key_state, card_of)


# ---- the clientside drawing of a card from the store --------------------------------------------

def copy_js(card: str, body: str, once: int = 0) -> str:
    """A clientside function (store, request) -> outputs: ``body`` (JS) runs with ``part`` =
    the store's part of ``card`` when the store holds the request's data (else null),
    ``loading`` = true while it does not (another selection's data, or none yet), and
    ``dc`` = window.dash_clientside.

    ``once`` (the number of outputs of ``body``): a card that keeps a user setting (the
    profile day) draws each load once. The function then takes a third
    argument, State of the card's "drawn" store, and returns one more output, that store:
    the store's "rev" it drew. A store change with the same rev (a pick's patch of the tab
    store) returns no_update everywhere."""
    head = "function (store, req, drawn) {\n" if once else "function (store, req) {\n"
    js = (head +
          "  var dc = window.dash_clientside;\n"
          "  var fresh = !!(store && req && JSON.stringify(store.key) === JSON.stringify(req.key));\n"
          f"  var part = fresh && store.parts ? (store.parts[{card!r}] || null) : null;\n"
          "  var loading = !fresh;\n")
    if not once:
        return js + f"{body}\n" + "}"
    return (js +
            "  var rev = fresh && store.rev ? store.rev : null;\n"
            "  if (rev !== null && rev === drawn) {\n"
            f"    var keep = []; for (var i = 0; i < {once + 1}; i++) {{ keep.push(dc.no_update); }}\n"
            "    return keep;\n"
            "  }\n"
            "  var out = (function () {\n"
            f"{body}\n"
            "  })();\n"
            "  return out.concat([rev]);\n"
            "}")


# ---- Full-mode zoom (shared by the graph cards) ---------------------------------------------------

def zoom_view(loaded: Loaded, keys: list, drawn_rows: list, fig) -> dict | None:
    """The view store of a graph card (what ``zoom`` needs), None without traces."""
    if not keys:
        return None
    req = loaded.req
    return {"key": req.data.get("key"), "scope": req.scope, "logger": req.logger, "mode": loaded.mode, "keys": keys,
            "rows": figures.row_layout(drawn_rows, fig), "range": _iso(loaded.shown), "home": _iso(loaded.home),
            "period": _iso(loaded.period), "note": loaded.note, "window": _iso(loaded.window),
            "heading": what(req, loaded.loggers if req.logger is None else None), "station": req.station,
            "devices": req.devices, "fetch": req.data.get("fetch"), "extra": req.extra,
            "home_axis": _iso(loaded.home_axis) if loaded.home_axis != loaded.home else None,
            "bounds": _iso(loaded.bounds)}


def fetch_window(client, view: dict, window):
    """(series, info parts, logger names, comparison Selected) of a Full zoom: /raw for the
    window, through the load's getter (installation, or the device's filtered fetch), joined
    as the load joins it; plus one filtered /raw request per comparison pick of the view
    (``view["compare"]``, set by the comparison card's composition; ``fetch_comparison``)."""
    model = {"station": view.get("station"), "devices": view.get("devices") or []}
    result = GETTERS[view.get("fetch") or "installation"](client, "raw", view, *window)
    joined = join.join(api_client.split_by_logger(result.series, model))
    names = None if view.get("logger") else [join.short_label(lg) for lg in joined.loggers]
    parts = [(v2_texts.INFO_KIND_RAW, result)]
    compared = []
    if view.get("compare"):
        compared, more = fetch_comparison(client, view["compare"], "raw", *window, view.get("logger"), model)
        parts += more
    return joined.series, parts, names, compared


def _by_key(series: dict) -> dict:
    """API/join key -> Selected of a series dict, converted as figures.rows converts them
    (pressure in kPa); keys outside figures.rows as they are."""
    out = {k: api_client.Selected(k, k, s.details.get("unit"), s) for k, s in series.items()}
    out.update({sel.key: sel for row in figures.rows(series) for sel in row.items})
    return out


def _pair(pair):
    if not pair:
        return None
    lo, hi = (v2_callbacks.parse_time(t) for t in pair)
    return (lo, hi) if lo is not None and hi is not None else None


def zoom(client, relayout, view):
    """v2.callbacks.zoom for a v3 graph card: None (nothing to do), or {"window", and in Full
    "range", "patch", "info", "heading"}. Full: /raw only for the part of the window inside
    the tab's data (``view["bounds"]``, T9; none outside it: the traces emptied); autorange
    loads the home window again and, when the load's x axis differs from it (less than a year
    of data: ``view["home_axis"]``), puts that axis back (each x axis's range, with a new axis
    ``uirevision`` so Plotly does not keep its autorange). Raises ApiError."""
    if not view or view.get("mode") not in ("daily", "full"):
        return None
    target = v2_callbacks.zoom_target(relayout)
    if target is None:
        return None
    axis = None
    if target == "overview":
        window = tuple(v2_callbacks.parse_time(t) for t in (view.get("home") or view["range"]))
        zoomed, note = False, view.get("note")
        axis = _pair(view.get("home_axis"))
    else:
        clipped = v2_callbacks.zoom_window(target, view)
        if clipped is None:
            return None
        (window, limited), zoomed = clipped, True
        note = v2_texts.INFO_ZOOM_LIMIT if limited else None
    out = {"window": _iso(window) if zoomed else None}
    if view["mode"] != "full":
        return out
    bounds = _pair(view.get("bounds"))
    fetched = v2_callbacks.clip_window(window, bounds) if bounds else window
    out["range"] = _iso(fetched or window)
    if fetched:
        series, parts, names, compared = fetch_window(client, view, fetched)
    else:                   # the window holds none of the tab's data: no request
        series, parts, names, compared = {}, [], (None if view.get("logger") else []), []
    shown = fetched or window
    by_key = _by_key(series)
    by_key.update({sel.key: sel for sel in compared})
    patch = Patch()
    bins, bin_of = [], {}
    for i, key in enumerate(view["keys"]):
        if key is None:
            continue
        sel = by_key.get(key)
        d = (figures.raw_trace_data(sel, *shown) if sel is not None
             else {"x": [], "y": [], "mode": "lines", "bin_seconds": None})
        if d["bin_seconds"] is not None:
            bins.append(d["bin_seconds"])
            bin_of[key] = d["bin_seconds"]
        patch["data"][i]["x"] = d["x"]
        patch["data"][i]["y"] = d["y"]
        patch["data"][i]["mode"] = d["mode"]
    for title, keys, i in view.get("rows") or []:
        row_bins = [bin_of[k] for k in keys if k in bin_of]
        patch["layout"]["annotations"][i]["text"] = figures.row_title(title, "raw", max(row_bins) if row_bins else None)
    if axis is not None:        # autorange: back to the load's one-year axis, not to the data
        revision = uuid.uuid4().hex[:8]
        for r in range(1, len(view.get("rows") or []) + 1):
            name = "xaxis" if r == 1 else f"xaxis{r}"
            patch["layout"][name]["range"] = [figures._plotly_time(t) for t in axis]
            patch["layout"][name]["autorange"] = False
            patch["layout"][name]["uirevision"] = revision
    what_ = v2_callbacks._full_what(shown[0], shown[1], max(bins) if bins else None, zoomed)
    logger.info("v3 zoom %s %s %s..%s: %d request(s), API %.2f s, %d bytes", view["scope"], view.get("logger"),
                shown[0].isoformat(), shown[1].isoformat(), sum(len(r.requests) for _, r in parts),
                sum(r.wall_seconds for _, r in parts), sum(r.bytes for _, r in parts))
    out.update(patch=patch, info=v2_callbacks.info_parts(what_, parts, note, names),
               heading=v2_callbacks.heading(view.get("heading"), *shown, times=zoomed) if view.get("heading") else None)
    return out


def zoom_outputs(client, relayout, view):
    """(figure patch, view patch, message, heading, info, key store patch) of a relayout."""
    keep = (no_update,) * 6
    try:
        r = zoom(client, relayout, view)
    except api_client.ApiError as e:        # the client logged it
        return (no_update, no_update, _alert(str(e), "danger"), no_update, no_update, no_update)
    except Exception:
        logger.exception("v3 zoom failed (%s)", relayout)
        return (no_update, no_update, _alert(v2_texts.UNEXPECTED, "danger"), no_update, no_update, no_update)
    if r is None:
        return keep
    view_patch, key_patch = Patch(), Patch()
    view_patch["window"] = r["window"]
    key_patch["window"] = r["window"]
    if "range" in r:
        view_patch["range"] = r["range"]
    if "patch" not in r:        # Daily: no request, nothing redrawn
        return no_update, view_patch, no_update, no_update, no_update, key_patch
    return r["patch"], view_patch, None, r["heading"] or no_update, r["info"], key_patch


def register_zoom(app, page, card: str):
    """The Full-mode zoom of a graph card: its ``card_id(card, scope, "graph")`` relayoutData,
    its view store ``card_id(card, scope, "view")``. The callback is named ``zoom_<card>``
    (one per card: the tests pick a callback by name)."""

    def zoom_graph(relayout, view):
        return zoom_outputs(page.client, relayout, view)

    zoom_graph.__name__ = zoom_graph.__qualname__ = f"zoom_{card}"
    return app.callback(
        Output(card_id(card, MATCH, "graph"), "figure", allow_duplicate=True),
        Output(card_id(card, MATCH, "view"), "data", allow_duplicate=True),
        Output(status_id(MATCH, "message"), "children", allow_duplicate=True),
        Output(status_id(MATCH, "heading"), "children", allow_duplicate=True),
        Output(status_id(MATCH, "info"), "children", allow_duplicate=True),
        Output(key_id(MATCH), "data", allow_duplicate=True),
        Input(card_id(card, MATCH, "graph"), "relayoutData"),
        State(card_id(card, MATCH, "view"), "data"),
        prevent_initial_call=True,
    )(zoom_graph)
