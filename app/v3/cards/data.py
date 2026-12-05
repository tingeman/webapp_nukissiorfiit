"""Tab data loading of the v3 page (docs/plan/PLAN_v3-layout.md, T5), shared by every tab.

One server callback (``load_tab``) loads the data of the active tab, one Full-mode zoom
callback per graph card (``register_zoom``) refetches the visible window; the cards draw from
the tab's store in the browser (clientside callbacks: no request, not even to this server).

The components (dict ids; "scope" is the tab's scope, so ``MATCH`` serves every tab)
-----------------------------------------------------------------------------------

Outside the tab content (``v3.layout.tab_stores``, made anew for each station model; they
outlive a switch of tabs):

    store_id(scope)  {"card": "tab-store", ...}  the tab's data: None, or {"key", "fetch",
                     "mode", "parts": {card name: that card's part}, "error"}
    key_id(scope)    {"card": "tab-key", ...}    small: {"key" (None after an error), "window"
                     (the zoom, for the Daily/Full switch), "loaded_window", "message",
                     "heading", "info", "picks" (the comparison picks, T8)}: what the loader
                     needs to decide whether to fetch, and the status to show again on a
                     revisit, without sending the data store up

Inside the tab content (``status(scope, request)``, placed at the top of the content by
``v3.callbacks`` for a tab that has a fetcher, ``v3.tabs.fetcher_of``):

    request_id(scope)        {"card": "tab-request", ...}  dcc.Store: the request (below)
    status_id(scope, part)   {"card": "tab-status", "part": "message" | "heading" | "info"}

The request
-----------
``request(...)`` (a dict, JSON) says what the tab needs: {"key": cache_key(scope, logger,
start, end, mode), "fetch": a FETCHERS name, "scope", "station", "label" (the heading's
first part), "logger" (the logger dropdown's value), "start", "end" ("YYYY-MM-DD"), "mode"
("daily" / "full"), "cards": the tab's card names, "devices": the station model's devices
(without their sensors: split_by_logger and join.join need only the logger entries),
"extra": anything a fetcher needs besides (T7: the picked device; T8: comparison picks)}.
An ``extra`` dict with a "key" adds that key as a sixth element of the cache key (the picked
device: another device is another load). ``PREPARE[fetch](model, logger)`` gives the
initial (extra, label) of a fetcher that needs one (``"devices"``: the default device).
``with_extra(req, extra)`` is the request with another extra (and key).
``v3.callbacks.show_tab`` builds the tab content, with the request, whenever the tab, the
station model, the logger, the period or Daily/Full changes. Anything else that changes the
request store's data (the device picker of T7, ``with_extra``) triggers a load too.

The load (``load_tab``, plain function ``load_outputs``)
--------------------------------------------------------
Input: the request store (so it runs once per new tab content: its initial call, after
show_tab, which waits for the period picker and the tabs; and whenever the request changes).
State: the key store only (the data store is never sent to the server).

- request["key"] == key store's "key": no request; the store stays, the status comes from
  the key store (a revisit of the tab with the same controls).
- else: ``FETCHERS[request["fetch"]](client, req, need_daily)`` -> ``Loaded``, then each card
  module of the tab that has ``store_part(loaded) -> dict`` (JSON) gives its part; the store
  becomes {"key", "parts", ...}, the key store the new key and status. ``need_daily``: some
  card of the tab has ``NEEDS_DAILY = True`` (profile, trumpet): in Full mode the fetcher
  then also fetches the daily aggregates of the loaded range (as v2 does for its profile).
- ApiError: the alert (``str(e)``), the heading names the problem; the store gets the key
  with no parts (the cards show their empty state) and the key store key None, so the next
  visit tries again. Any other exception: logged, texts.UNEXPECTED.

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
(``fetch_installation``): the installation's series (``installation=``), with a single logger
narrowed to it, split by logger and joined (``join.join``: the logger and borehole changes);
Daily: /daily for the period; Full: /raw for the period's last year at most (v2's
``full_period``; a zoom kept across the switch: that window), plus, with ``need_daily``, /daily
for the same days. T6 (mast tab) uses the same fetcher.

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
- open a tab, Full: /raw for at most one year (one request with raw_chunk_years=1), then
  /daily for the same days (profile and trumpet)
- back to a tab with the same controls: none
- Full zoom or pan: /raw for the visible window (one request); Daily zoom: none
- profile day, envelope, trumpet year: none (drawn in the browser)

Full-mode zoom (``register_zoom(app, page, card)``): as v2's zoom (v2.callbacks.zoom): the
graph's relayoutData -> ``zoom(client, relayout, view)`` -> /raw of the installation for the
window (cut to the period and to one year), joined, thinned and patched into the traces by
key, plus the row titles; autorange goes back to the loaded range. The card keeps the view
(``zoom_view``) in its own store ``card_id(card, scope, "view")``.

Comparison picks (T8, ``v3.cards.compare``; read its docstring for the whole design)
-----------------------------------------------------------------------------------
The picks of a tab ("Compare with…", at most 2 series values of the station model) are kept
in its key store (``"picks"``), so they survive a switch of tabs and are cleared with the
stores on a mast change. A request of a tab with a comparison card carries ``"compare"``: the
series items the card may compare with ({"value", "label", "fetch"}, already limited to the
selected logger, the card's own series left out; ``request(..., compare=...)``). The loader:

- keeps the key store's picks that are still in the request's ``compare`` (a logger change
  drops the others), also after an error;
- after the tab's own fetch, if there are picks and the tab has data: ``fetch_comparison``,
  one filtered request per picked series per chunk (``Client.filtered_daily``/``filtered_raw``
  with the item's ``fetch``, the selected single logger added), for the same days (Daily) or
  raw window (Full) as the tab's data; joined per logger (``split_by_logger`` + ``join``) as
  the tab's own series; into ``Loaded.comparison`` (failure: ``Loaded.compare_error``, an
  alert; the tab's own data is still drawn).

A pick change does not go through the loader (no request for the tab's own data): see
``v3.cards.compare``. The Full zoom refetches the picks too: ``fetch_window`` adds one filtered
/raw request per pick (the composed view's ``"compare"``) and ``zoom`` patches their traces.
"""
from __future__ import annotations

import dataclasses
import datetime as dt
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
STATUS = "tab-status"


def store_id(scope) -> dict:
    return {"card": STORE, "scope": scope}


def key_id(scope) -> dict:
    return {"card": KEY, "scope": scope}


def request_id(scope) -> dict:
    return {"card": REQUEST, "scope": scope}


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
    return {k: d.get(k) for k in ("id", "value", "label", "display_name", "station", "first", "last")}


def request(model: dict, scope: str, logger_value, start, end, mode, cards, fetch: str,
            label: str | None = None, extra=None, compare=None) -> dict:
    """The request of a tab (see the module docstring); ``compare``: the comparison items of
    the tab's comparison card (``v3.cards.compare.request_items``), None without one."""
    mode = "full" if mode == "full" else "daily"
    if extra is None and fetch in PREPARE:
        extra, own_label = PREPARE[fetch](model, logger_value)
        label = own_label or label
    req = {"key": cache_key(scope, logger_value, start, end, mode), "fetch": fetch, "scope": scope,
           "station": (model or {}).get("station"), "label": label or scope, "logger": logger_value,
           "start": start, "end": end, "mode": mode, "cards": list(cards),
           "devices": [_device_entry(d) for d in (model or {}).get("devices") or []], "extra": None}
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
    of its device sensors with data (station_model), "default" picked by default_device}."""
    device = next((d for d in (model or {}).get("devices") or [] if d.get("value") == device_value), None)
    names = [s["name"] for s in (device or {}).get("sensors") or [] if s.get("name") and s.get("timeseries")]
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
    home         (lo, hi) what autorange goes back to
    period       (lo, hi) the selected period (a zoom stays inside it)
    window       the zoom kept across the switch (lo, hi) or None
    note         a note for the info line (the one-year limit) or None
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


def _get_installation(client, kind: str, source: dict, lo, hi):
    """/raw or /daily of an installation (``installation=``), narrowed to a single logger."""
    get = client.installation_raw if kind == "raw" else client.installation_daily
    return get(source["scope"], lo, hi, logger_value=source.get("logger"))


def _get_device(client, kind: str, source: dict, lo, hi):
    """/raw or /daily of a device's device sensors: one filtered request per chunk."""
    extra = source.get("extra") or {}
    get = client.filtered_raw if kind == "raw" else client.filtered_daily
    return get(source.get("station"), lo, hi, sensor_names=extra.get("sensor_names"), logger=extra.get("device"))


GETTERS = {"installation": _get_installation, "devices": _get_device}


def _source(req: Request) -> dict:
    return {"scope": req.scope, "station": req.station, "logger": req.logger, "extra": req.extra}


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
    no device sensors: no request) and ApiError."""
    extra = req.extra if isinstance(req.extra, dict) else {}
    if not extra.get("device"):
        raise RequestProblem(texts.DEVICES_NONE, "info")
    if not extra.get("sensor_names"):
        raise RequestProblem(texts.DEVICE_NO_SENSORS.format(device=device_name(req, extra["device"])), "info")
    return _load(client, req, need_daily, "devices")


def _load(client, req: Request, need_daily: bool, fetch: str) -> Loaded:
    """The Daily/Full load of a request through ``GETTERS[fetch]``."""
    get = GETTERS[fetch]
    source = _source(req)
    start, end = req.start, req.end
    period = v2_callbacks.day_bounds(start, end)
    revision = uuid.uuid4().hex[:8]
    if req.mode == "full":
        zoomed = v2_callbacks.zoomed_full(req.window, start, end) if req.window else None
        if zoomed:                  # the switch keeps the zoom: raw for the window only
            shown, home, limited = zoomed
            note = v2_texts.INFO_ZOOM_LIMIT if limited else None
        else:
            first, last, limited = v2_callbacks.full_period(start, end)
            shown = home = v2_callbacks.day_bounds(first, last)
            note = v2_texts.INFO_FULL_LIMIT if limited else None
        raw = get(client, "raw", source, *shown)
        joined = _joined(raw, req)
        loaded = Loaded(req=req, mode="full", series=joined.series, changes=joined.changes, loggers=joined.loggers,
                        shown=shown, home=home, period=period, window=shown if zoomed else None, note=note,
                        parts=[(v2_texts.INFO_KIND_RAW, raw)], revision=revision)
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
    without picks or without data of the tab's own. An ApiError goes into
    ``loaded.compare_error``."""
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
        return (key_state.get("message"), key_state.get("heading"), key_state.get("info"),
                no_update, restore)
    if remembered_device(req, key_state):       # the device card's picker changes the request
        return (no_update,) * 5
    key = (req or {}).get("key")
    picks = kept_picks((key_state or {}).get("picks"), req)
    try:
        r = parse_request(req, key_state)
    except RequestProblem as e:
        return _alert(str(e), e.color), None, None, {"key": key, "parts": {}}, {"key": None, "picks": picks}
    modules = [card_of(name) for name in r.cards]
    try:
        fetch = FETCHERS[req.get("fetch") or "installation"]
        t0 = time.perf_counter()
        loaded = fetch(client, r, any(getattr(m, "NEEDS_DAILY", False) for m in modules))
        load_comparison(client, loaded, picks)
        parts = card_parts(loaded, modules)
    except RequestProblem as e:             # nothing to load (no request made): a note
        message = _alert(str(e), e.color)
        heading = v2_callbacks.heading(what(r), r.start, r.end, v2_texts.HEADING_NO_DATA)
        return (message, heading, None, {"key": key, "fetch": req.get("fetch"), "parts": {}},
                {"key": key, "window": None, "loaded_window": None, "message": message, "heading": heading,
                 "info": None, "picks": picks})
    except api_client.ApiError as e:        # the client logged it
        return failed(r, str(e), str(e), key, picks)
    except Exception:       # a bug or an unexpected payload: message, log, page stays usable
        logger.exception("v3 load %s %s %s..%s (%s) failed", r.scope, r.logger_value, r.start, r.end, r.mode)
        return failed(r, v2_texts.UNEXPECTED, v2_texts.UNEXPECTED, key, picks)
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
    store = {"key": key, "fetch": req.get("fetch"), "mode": loaded.mode, "parts": parts}
    window = _iso(loaded.window)
    key_data = {"key": key, "window": window, "loaded_window": window,
                "message": message, "heading": heading, "info": info, "picks": loaded.picks}
    return message, heading, info, store, key_data


def failed(r: Request, message: str, reason: str, key, picks=()):
    """The loader's outputs when nothing could be loaded (the picks are kept)."""
    heading = v2_callbacks.heading(what(r), r.start, r.end, v2_texts.HEADING_FAILED.format(reason=reason))
    return (_alert(message, "danger"), heading, None, {"key": key, "parts": {}, "error": message},
            {"key": None, "picks": list(picks)})


def register(app, page, card_of):
    """Register the loader on the v3 Dash instance (once; ``card_of``: v3.tabs.card)."""

    @app.callback(
        Output(status_id(MATCH, "message"), "children"),     # first: inside the tab content
        Output(status_id(MATCH, "heading"), "children"),
        Output(status_id(MATCH, "info"), "children"),
        Output(store_id(MATCH), "data"),
        Output(key_id(MATCH), "data"),
        Input(request_id(MATCH), "data"),
        State(key_id(MATCH), "data"),
    )
    def load_tab(req, key_state):
        return load_outputs(page.client, req, key_state, card_of)


# ---- the clientside drawing of a card from the store --------------------------------------------

def copy_js(card: str, body: str) -> str:
    """A clientside function (store, request) -> outputs: ``body`` (JS) runs with ``part`` =
    the store's part of ``card`` when the store holds the request's data (else null),
    ``loading`` = true while it does not (another selection's data, or none yet), and
    ``dc`` = window.dash_clientside."""
    return ("function (store, req) {\n"
            "  var dc = window.dash_clientside;\n"
            "  var fresh = !!(store && req && JSON.stringify(store.key) === JSON.stringify(req.key));\n"
            f"  var part = fresh && store.parts ? (store.parts[{card!r}] || null) : null;\n"
            "  var loading = !fresh;\n"
            f"{body}\n"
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
            "devices": req.devices, "fetch": req.data.get("fetch"), "extra": req.extra}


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


def zoom(client, relayout, view):
    """v2.callbacks.zoom for a v3 graph card: None (nothing to do), or {"window", and in Full
    "range", "patch", "info", "heading"}. Raises ApiError."""
    if not view or view.get("mode") not in ("daily", "full"):
        return None
    target = v2_callbacks.zoom_target(relayout)
    if target is None:
        return None
    if target == "overview":
        window = tuple(v2_callbacks.parse_time(t) for t in (view.get("home") or view["range"]))
        zoomed, note = False, view.get("note")
    else:
        clipped = v2_callbacks.zoom_window(target, view)
        if clipped is None:
            return None
        (window, limited), zoomed = clipped, True
        note = v2_texts.INFO_ZOOM_LIMIT if limited else None
    out = {"window": _iso(window) if zoomed else None}
    if view["mode"] != "full":
        return out
    out["range"] = _iso(window)
    series, parts, names, compared = fetch_window(client, view, window)
    by_key = _by_key(series)
    by_key.update({sel.key: sel for sel in compared})
    patch = Patch()
    bins, bin_of = [], {}
    for i, key in enumerate(view["keys"]):
        if key is None:
            continue
        sel = by_key.get(key)
        d = (figures.raw_trace_data(sel, *window) if sel is not None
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
    what_ = v2_callbacks._full_what(window[0], window[1], max(bins) if bins else None, zoomed)
    logger.info("v3 zoom %s %s %s..%s: %d request(s), API %.2f s, %d bytes", view["scope"], view.get("logger"),
                window[0].isoformat(), window[1].isoformat(), sum(len(r.requests) for _, r in parts),
                sum(r.wall_seconds for _, r in parts), sum(r.bytes for _, r in parts))
    out.update(patch=patch, info=v2_callbacks.info_parts(what_, parts, note, names),
               heading=v2_callbacks.heading(view.get("heading"), *window, times=zoomed) if view.get("heading") else None)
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
