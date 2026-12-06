"""The ground temperature profile (v3, PLAN_v3-layout_COMPLETE.md T4): a stable v3 entry point over
``v2.profile.store_data`` and ``v2.figures.profile_spec``. The browser draws the profile of
any day from the store (v2's assets/profile.js); nothing is computed here beyond v2.

    store(selected, scope, revision=None, changes=None, source=None, depth_max=None) -> dict
    spec(store_, revision, depth_max=None)                           -> dict (the figure template)
    has_profile(store_), last_day(store_), slider_marks(first, last), day_number(d)  (v2)

The v3 differences (the v2 page's profile is unchanged): the figure is ``PROFILE_HEIGHT``
(the near-square size, 600 px, next to the trumpet; PLAN_v3-trumpet.md T2) tall, not v2's
``figures.PROFILE_HEIGHT`` (460), and aligned with the trumpet beside it (T6, see
``v3.plots``): the margins ``SQUARE_MARGIN`` (v2: ``figures.PROFILE_MARGIN``, 10 px less on
top) and the depth axis from ``-DEPTH_PAD * depth`` to 0, ``depth`` the deeper of the store's
``depth_max`` and the ``depth_max`` given (the installation's, from the station model), not
v2's ``-1.08 * depth_max``.
"""
from __future__ import annotations

from v2 import figures
from v2 import profile as v2_profile

from . import DEPTH_PAD, SQUARE_HEIGHT, SQUARE_MARGIN, common_depth

PROFILE_HEIGHT = SQUARE_HEIGHT

has_profile = v2_profile.has_profile
last_day = v2_profile.last_day
slider_marks = v2_profile.slider_marks
day_number = v2_profile.day_number


def depth_range(store_: dict, depth_max: float | None = None) -> list:
    """The depth axis' range: ``[-DEPTH_PAD * d, 0]``, ``d`` the deeper of the store's
    ``depth_max`` and ``depth_max`` (1 m without either, as v2)."""
    d = common_depth(store_.get("depth_max"), depth_max) or 1.0
    return [-DEPTH_PAD * d, 0]


def spec(store_: dict, revision: str, depth_max: float | None = None) -> dict:
    """``figures.profile_spec``: the layout, traces and texts the browser draws with, the
    layout ``PROFILE_HEIGHT`` tall, with the margins ``SQUARE_MARGIN`` and the depth range
    ``depth_range(store_, depth_max)``."""
    out = figures.profile_spec(store_, revision)
    layout = out["layout"]
    out["layout"] = dict(layout, height=PROFILE_HEIGHT, margin=dict(SQUARE_MARGIN),
                         yaxis=dict(layout["yaxis"], range=depth_range(store_, depth_max)))
    return out


def store(selected: list, scope, revision=None, changes=None, source=None, depth_max=None) -> dict:
    """The profile store of a ground temperature selection (``api_client.Selected`` with a
    DailySeries each, shallow to deep, as ``api_client.ground_temperature`` returns them),
    with the drawing template (``"draw"``), the logger change lines (``"shapes"``) and
    ``"source"``, as the v2 page's profile store. ``scope`` identifies the data (v2: the
    logger value; v3: e.g. the installation and logger), ``revision`` the uirevision
    (default: ``str(scope)``), ``depth_max`` the depth the axis reaches at least (``spec``).
    Without data: ``v2.profile.empty(scope)``."""
    out = v2_profile.store_data(selected, scope)
    if v2_profile.has_profile(out):
        out["draw"] = spec(out, revision if revision is not None else str(scope), depth_max)
        out["shapes"] = figures.change_shapes(changes)
        out["source"] = source
    return out
