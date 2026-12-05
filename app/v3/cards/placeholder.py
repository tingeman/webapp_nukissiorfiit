"""The placeholder card: a titled, empty card standing in for a card type that has no module
yet (``v3.tabs`` uses it for every card name not in ``tabs.MODULES``). No callbacks, no data.

``for_card(name)`` gives an object with the card interface (v3/cards/__init__.py) for that
name: its ``layout(scope, tab)`` is the card's title (``texts.CARD_TITLES``) and a note, with
the id ``{"card": name, "scope": scope}``, so a test (or the real card later) finds it where
the real card will be.
"""
from __future__ import annotations

import dash_bootstrap_components as dbc
from dash import html

from .. import texts
from . import TabContext, card_id

NAME = "placeholder"


class Placeholder:
    """The placeholder for one card name (see the module docstring)."""

    def __init__(self, name: str):
        self.NAME = name

    def layout(self, scope: str, tab: TabContext | None = None):
        return layout(scope, tab, name=self.NAME)

    def register(self, app, page) -> None:      # noqa: ARG002  (no callbacks)
        return None


def for_card(name: str) -> Placeholder:
    return Placeholder(name)


def layout(scope: str, tab: TabContext | None = None, name: str = NAME):
    title = texts.CARD_TITLES.get(name, name)
    return dbc.Card(dbc.CardBody([
        html.Div(title, className="nuki-card-title"),
        html.P(texts.CARD_PLACEHOLDER, className="nuki-v3-placeholder mb-0"),
    ]), id=card_id(name, scope), className="nuki-card nuki-v3-card mb-3")


def register(app, page) -> None:        # noqa: ARG001  (no callbacks)
    return None
