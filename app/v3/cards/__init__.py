"""Card components of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, "Module structure").

A card is one titled box of the page (a time series, a profile, a download form, ...) that can
be placed in any tab, or later on another page. Each card type is one module here; the figures
it draws come from the pure builders in ``v3.plots``, its data from ``v2.api_client`` (never
HTTP in the card itself).

The interface of a card module
------------------------------

    NAME: str
        The card's name: the module name (``"gt_timeseries"``), also its title key in
        ``v3.texts.CARD_TITLES`` and the ``"card"`` value of its component ids.

    layout(scope: str, tab: TabContext) -> Dash component
        The card for one scope, built when its tab is opened (``v3.callbacks``, tab content).
        Plain components only, no API request: the card fetches its data from its own
        callbacks. ``scope`` is the tab's (``TabContext.scope``): an installation identifier,
        ``tabs.DEVICES`` for the Recording devices tab or ``tabs.STATION`` for a station-level
        card below the tabs (the download).

    register(app, page: PageContext) -> None
        Registers the card's callbacks on the v3 Dash instance, once per app (not per scope),
        with ``app.callback`` (never the global ``dash.callback``, see v2/__init__.py).

Component ids
-------------
Every component of a card has a dict id ``{"card": NAME, "scope": scope}``, with an extra key
to tell the card's components apart, e.g. ``{"card": "gt_profile", "scope": scope, "part":
"graph"}``. The card's callbacks use ``MATCH`` on ``"scope"``, so one registration serves
every instance (both boreholes of a station, say), and the ids never clash between tabs or
with the page's own (string) ids.

The page's components a card may use (``v3.layout``): ``mast``, ``logger``, ``period``
(start_date, end_date), ``resolution`` ("daily" / "full"), ``model`` (the station model, see
``api_client.station_model``) and ``masts``.

The per-tab data store
----------------------
Each tab (scope) has a data store ``tabs.store_id(scope)`` = ``{"card": "tab-store", "scope":
scope}`` and a small key store ``tabs.key_id(scope)``, outside the tab content, so they
outlive a switch of tabs (made anew when the mast changes, which also clears a tab's
comparison picks). The data is ``None`` (nothing loaded) or ``{"key": tabs.cache_key(...),
"parts": {card name: part}, ...}``: the key is (scope, logger, start, end, mode).

The loading is shared, in ``v3.cards.data`` (read its docstring): one loader callback per page
fetches the active tab's data when its key store holds another key than the tab's request
(``tabs.FETCHERS`` picks the fetch function by kind; a clientside gate keeps a request that
is being loaded already from reaching it), and asks every card module of the tab for its
part. A card that draws from the tab's data adds to the interface above:

    store_part(loaded: data.Loaded) -> dict      (optional)
        The card's part of the tab store (JSON: figures as dicts, the zoom view, ...),
        computed on the server once per load. Cards draw it in the browser with a clientside
        callback (``data.copy_js``: Input the tab store, State the tab's request), so
        switching back to a tab draws it again without any request.
    own_series(item, scope) -> bool               (optional)
        The card has a "Compare with…" picker (``v3.cards.compare``): whether a station
        model series item is one of the card's own series (left out of the options). The
        tab's request then carries the comparison items (``data.request(compare=...)``).
    NEEDS_DAILY: bool                            (optional, default False)
        The card needs daily data also in Full mode (the profile): the fetcher then adds
        one /daily request set for the loaded range.
    tab_stores(scope) -> list of dcc.Store        (optional)
        A card with data of its own (the trumpet: the installation's whole record, fetched
        after the tab's load, ``v3.cards.trumpet``): its stores outside the tab content, made
        with the tab's stores (``v3.layout.tab_stores``), so they outlive a switch of tabs.

Only the active tab's content exists (lazy loading), so only the active tab fetches.

Which cards a tab gets is decided in ``v3.tabs`` (by installation kind); a card name without
a module yet is shown as the ``placeholder`` card.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class PageContext:
    """What a card's callbacks need from the page, given to ``register`` once:
    ``client`` the process's api_client.Client, ``url_prefix`` the page's prefix,
    ``download_budget_s`` the download's time budget (None: DOWNLOAD_TIME_BUDGET_S of
    config.settings, read at each download, as on the v2 page)."""
    client: object
    url_prefix: str
    download_budget_s: float | None = None


@dataclass(frozen=True)
class TabContext:
    """What ``layout`` gets about the tab it is placed in (plain data):

    scope         the tab's scope (installation identifier, tabs.DEVICES or tabs.STATION)
    station       the station identifier
    installation  the installation entry of the station model (None for devices/station)
    logger        the logger dropdown's value (a logger value or "all:<mast>"), may be None
    disabled      the selected logger recorded nothing in this scope
    series        the station model's series items recorded by the selected logger (all of
                  them with All loggers): what a comparison picker may offer (T8,
                  v3.cards.compare)
    """
    scope: str
    station: str | None = None
    installation: dict | None = field(default=None, hash=False)
    logger: str | None = None
    disabled: bool = False
    series: tuple = field(default=(), hash=False)

    @property
    def kind(self) -> str | None:
        return (self.installation or {}).get("kind")


def card_id(name: str, scope: str, part: str | None = None) -> dict:
    """The dict id of a card component (see above)."""
    out = {"card": name, "scope": scope}
    if part is not None:
        out["part"] = part
    return out
