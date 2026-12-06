"""The ground temperature profile (v3, PLAN_v3-layout_COMPLETE.md T4): a stable v3 entry point over
``v2.profile.store_data`` and ``v2.figures.profile_spec``. The browser draws the profile of
any day from the store (v2's assets/profile.js); nothing is computed here beyond v2.

    store(selected, scope, revision=None, changes=None, source=None) -> dict
    spec(store_, revision)                                           -> dict (the figure template)
    has_profile(store_), last_day(store_), slider_marks(first, last), day_number(d)  (v2)

The one v3 difference: the figure is ``PROFILE_HEIGHT`` (the near-square size, 600 px, next to
the trumpet; PLAN_v3-trumpet.md T2) tall, not v2's ``figures.PROFILE_HEIGHT`` (460, unchanged
on the v2 page).
"""
from __future__ import annotations

from v2 import figures
from v2 import profile as v2_profile

from . import SQUARE_HEIGHT

PROFILE_HEIGHT = SQUARE_HEIGHT

has_profile = v2_profile.has_profile
last_day = v2_profile.last_day
slider_marks = v2_profile.slider_marks
day_number = v2_profile.day_number


def spec(store_: dict, revision: str) -> dict:
    """``figures.profile_spec``: the layout, traces and texts the browser draws with, the
    layout ``PROFILE_HEIGHT`` tall."""
    out = figures.profile_spec(store_, revision)
    out["layout"] = dict(out["layout"], height=PROFILE_HEIGHT)
    return out


def store(selected: list, scope, revision=None, changes=None, source=None) -> dict:
    """The profile store of a ground temperature selection (``api_client.Selected`` with a
    DailySeries each, shallow to deep, as ``api_client.ground_temperature`` returns them),
    with the drawing template (``"draw"``), the logger change lines (``"shapes"``) and
    ``"source"``, as the v2 page's profile store. ``scope`` identifies the data (v2: the
    logger value; v3: e.g. the installation and logger), ``revision`` the uirevision
    (default: ``str(scope)``). Without data: ``v2.profile.empty(scope)``."""
    out = v2_profile.store_data(selected, scope)
    if v2_profile.has_profile(out):
        out["draw"] = spec(out, revision if revision is not None else str(scope))
        out["shapes"] = figures.change_shapes(changes)
        out["source"] = source
    return out
