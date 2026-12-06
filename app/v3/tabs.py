"""The installation tabs of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, "Tabs"): which tabs a
station has, which cards each tab gets, and the per-tab store. Plain functions (no Dash
callbacks, no HTTP); ``v3.callbacks`` and ``v3.layout`` use them.

Tabs come from the station model (``api_client.station_model``, already ordered boreholes,
masts, other kinds), one per installation, then ``DEVICES`` ("Recording devices"). A tab's
value is its scope: the installation identifier, or ``DEVICES``. With a single logger
selected, the tabs of installations that logger never recorded (not in the installation's
"loggers") are disabled.

Cards per tab: ``CARDS`` maps an installation kind to card names, ``OTHER_CARDS`` is for any
other kind, ``DEVICE_CARDS`` for the Recording devices tab and ``STATION_CARDS`` for the cards
below the tabs. ``MODULES`` maps a card name to its module (v3/cards/); a name without a module
is shown as the placeholder card. T5-T9 add their modules to ``MODULES``:

    gt_timeseries, gt_profile, trumpet   T5 (borehole)
    generic_lines                        T6 (mast and any other kind)
    devices                              T7 (Recording devices)
    download                             T9 (below the tabs)

Placement: the cards of a tab are full width, one below the other, in ``card_names`` order,
except the groups of ``ROWS`` (by kind): consecutive cards placed side by side in one row on
wide windows (``ROW_COL``: from xl, 1200 px), stacked below (PLAN_v3-trumpet.md T2: the
profile and the trumpet). ``card_rows`` gives the rows; ``v3.layout.tab_content`` builds them.
The card modules know nothing of their place, so they can go in any tab.

Tab data: ``FETCHERS`` maps an installation kind to the fetcher of its tab (a name of
``v3.cards.data.FETCHERS``; ``DEVICES`` for the Recording devices tab); a tab without one gets
no data request (``fetcher_of``). The tab's stores and the request are described in
v3/cards/data.py.
"""
from __future__ import annotations

from . import texts
from .cards import TabContext, data, download, generic_lines, gt_profile, gt_timeseries, placeholder, trumpet
from .cards import compare, devices

DEVICES = "_devices"        # scope (and tab value) of the Recording devices tab
STATION = "_station"        # scope of the station-level cards below the tabs

CARDS = {"borehole": ["gt_timeseries", "gt_profile", "trumpet"]}
OTHER_CARDS = ["generic_lines"]
DEVICE_CARDS = ["devices"]
STATION_CARDS = ["download"]
# cards side by side on wide windows (consecutive names of CARDS[kind]); ROW_COL the columns'
# widths (dbc.Col): each card full width (stacked) below xl, half of the row from xl on
ROWS = {"borehole": [("gt_profile", "trumpet")]}
ROW_COL = {"xs": 12, "xl": 6}

MODULES: dict = {          # card name -> card module; names missing here are placeholders
    gt_timeseries.NAME: gt_timeseries,
    gt_profile.NAME: gt_profile,
    trumpet.NAME: trumpet,
    generic_lines.NAME: generic_lines,
    devices.NAME: devices,
    download.NAME: download,
}

# installation kind (or DEVICES) -> the fetcher of its tab's data (v3.cards.data.FETCHERS);
# any other installation kind (and none) gets OTHER_FETCHER, as it gets OTHER_CARDS (T6);
# the Recording devices tab: the filtered fetch of the picked device (T7)
FETCHERS = {"borehole": "installation", "mast": "installation", DEVICES: "devices"}
OTHER_FETCHER = "installation"


def card(name: str):
    """The card module of a card name (the placeholder for that name while it has none)."""
    return MODULES.get(name) or placeholder.for_card(name)


def card_names(scope: str, kind: str | None = None) -> list:
    """The card names of a scope: by kind for an installation, DEVICE_CARDS, STATION_CARDS."""
    if scope == DEVICES:
        return list(DEVICE_CARDS)
    if scope == STATION:
        return list(STATION_CARDS)
    return list(CARDS.get(kind, OTHER_CARDS))


def card_rows(scope: str, kind: str | None = None) -> list:
    """The card names of a scope in rows: [[name], [name, name], ...]; a row of one card is
    full width, a longer one a ``ROWS`` group (side by side on wide windows)."""
    names = card_names(scope, kind)
    groups = ROWS.get(kind, []) if scope not in (DEVICES, STATION) else []
    out, i = [], 0
    while i < len(names):
        group = next((list(g) for g in groups if tuple(names[i:i + len(g)]) == tuple(g)), None)
        out.append(group or [names[i]])
        i += len(group) if group else 1
    return out


def all_card_modules() -> list:
    """Every card module the page may show (once each), for registering their callbacks."""
    names = [n for names in CARDS.values() for n in names] + OTHER_CARDS + DEVICE_CARDS + STATION_CARDS
    out, seen = [], set()
    for name in dict.fromkeys(names):
        module = card(name)
        if id(module) not in seen:
            seen.add(id(module))
            out.append(module)
    return out


store_id = data.store_id      # a tab's data store (v3/cards/data.py)
key_id = data.key_id          # a tab's key store
cache_key = data.cache_key    # (scope, logger, start, end, mode)


def fetcher_of(scope: str, kind: str | None = None) -> str | None:
    """The fetcher name of a tab's data (None: the tab loads no data): FETCHERS by kind,
    OTHER_FETCHER for an installation of any other kind; FETCHERS[DEVICES] for Recording
    devices, none for the station-level cards."""
    if scope == DEVICES:
        return FETCHERS.get(DEVICES)
    if scope == STATION:
        return None
    return FETCHERS.get(kind, OTHER_FETCHER)


def is_single_logger(logger_value) -> bool:
    return isinstance(logger_value, str) and bool(logger_value) and not logger_value.startswith("all:")


def kind_label(kind) -> str:
    if not kind:
        return texts.KIND_UNKNOWN
    return texts.KIND_LABELS.get(kind) or texts.KIND_OTHER.format(kind=str(kind).capitalize())


def installation_disabled(installation: dict, logger_value) -> bool:
    """The selected single logger recorded nothing at the installation."""
    return is_single_logger(logger_value) and logger_value not in (installation.get("loggers") or [])


def tab_items(model, logger_value) -> list:
    """[{"scope", "label", "disabled", "installation"}, ...] of the station model's tabs, in
    order (installations, then DEVICES); [] without a model."""
    if not model:
        return []
    items = []
    for inst in model.get("installations") or []:
        items.append({"scope": inst["identifier"],
                      "label": texts.TAB_LABEL.format(label=inst.get("label") or inst["identifier"],
                                                      kind=kind_label(inst.get("kind"))),
                      "disabled": installation_disabled(inst, logger_value),
                      "installation": inst})
    items.append({"scope": DEVICES, "label": texts.TAB_DEVICES, "disabled": False, "installation": None})
    return items


def active_tab(items, current):
    """The tab to show: the current one while it exists and is enabled, else the first
    enabled tab (None without one)."""
    enabled = [it["scope"] for it in items if not it["disabled"]]
    if current in enabled:
        return current
    return enabled[0] if enabled else None


def find_installation(model, scope):
    for inst in (model or {}).get("installations") or []:
        if inst["identifier"] == scope:
            return inst
    return None


def tab_context(model, scope, logger_value) -> TabContext:
    """The TabContext of a scope of the station model."""
    inst = find_installation(model, scope)
    return TabContext(scope=scope, station=(model or {}).get("station"), installation=inst,
                      logger=logger_value,
                      disabled=inst is not None and installation_disabled(inst, logger_value),
                      series=tuple(compare.logger_series(model, logger_value)))


def compare_card(scope: str, kind: str | None = None):
    """The card module of a tab with a comparison picker (``own_series``), or None."""
    for name in card_names(scope, kind):
        module = card(name)
        if hasattr(module, "own_series"):
            return module
    return None
