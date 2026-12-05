"""Card components of the v3 page (docs/plan/PLAN_v3-layout.md, "Module structure").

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
Each tab (scope) has one ``dcc.Store`` with id ``tabs.store_id(scope)`` =
``{"card": "tab-store", "scope": scope}``, outside the tab content, so it outlives a switch
of tabs (it is made anew when the mast changes, which also clears a tab's comparison picks).
Its data is ``None`` (nothing loaded) or ``{"key": tabs.cache_key(...), ...}``: the key is
(scope, logger, start, end, mode). A card's data callback reads the store first and fetches
only when the key differs from the current selection, then writes the store; the tab's other
cards (profile, trumpet) draw from the store without a request. Only the active tab's cards
exist (lazy loading), so only the active tab fetches.

Which cards a tab gets is decided in ``v3.tabs`` (by installation kind); a card name without
a module yet is shown as the ``placeholder`` card.
"""
from __future__ import annotations

from dataclasses import dataclass, field


@dataclass(frozen=True)
class PageContext:
    """What a card's callbacks need from the page, given to ``register`` once:
    ``client`` the process's api_client.Client, ``url_prefix`` the page's prefix."""
    client: object
    url_prefix: str


@dataclass(frozen=True)
class TabContext:
    """What ``layout`` gets about the tab it is placed in (plain data):

    scope         the tab's scope (installation identifier, tabs.DEVICES or tabs.STATION)
    station       the station identifier
    installation  the installation entry of the station model (None for devices/station)
    logger        the logger dropdown's value (a logger value or "all:<mast>"), may be None
    disabled      the selected logger recorded nothing in this scope
    """
    scope: str
    station: str | None = None
    installation: dict | None = field(default=None, hash=False)
    logger: str | None = None
    disabled: bool = False

    @property
    def kind(self) -> str | None:
        return (self.installation or {}).get("kind")


def card_id(name: str, scope: str, part: str | None = None) -> dict:
    """The dict id of a card component (see above)."""
    out = {"card": name, "scope": scope}
    if part is not None:
        out["part"] = part
    return out
