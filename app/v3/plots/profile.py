"""The ground temperature profile (v3, PLAN_v3-layout_COMPLETE.md T4): a stable v3 entry point over
``v2.profile.store_data`` and ``v2.figures.profile_spec``. The browser draws the profile of
any day from the store (v2's assets/profile.js, then ``v3.cards.gt_profile.DRAW_JS``); nothing
is computed here beyond v2.

    store(selected, scope, revision=None, changes=None, source=None, depth_max=None) -> dict
    spec(store_, revision, depth_max=None, style=PROFILE_STYLE)      -> dict (the figure template)
    depth_range(store_, depth_max=None), depth_label(depth)
    has_profile(store_), last_day(store_), slider_marks(first, last), day_number(d)  (v2)

The v3 differences (the v2 page's profile is unchanged): size, margins and font sizes are
``v3.plots.style.PROFILE_STYLE`` (PLAN_v3-trumpet.md T8: 450 px tall; ``PROFILE_HEIGHT`` is its
height), not v2's ``figures.PROFILE_HEIGHT`` (460) and ``figures.PROFILE_MARGIN``; the style
derives from ``style.SQUARE_BASE``, as the trumpet's, so the profile is aligned with the
trumpet beside it (T6, see ``v3.plots``: same height and margins), and the depth axis runs
from ``DEPTH_PAD * depth`` down to 0, ``depth`` the deeper of the store's ``depth_max`` and
the ``depth_max`` given (the installation's, from the station model), not v2's
``-1.08 * depth_max``. Its fonts are the v2 profile's (tick labels 13 px, axis titles 16,
legend 12), set explicitly from the style.

Depths are positive, as in the trumpet (T7): the depth axis is the trumpet's, reversed
(``[DEPTH_PAD * depth, 0]``: 0 at the top, positive tick labels downwards), titled
``texts.PROFILE_YAXIS`` ("Depth [m]"; the temperature axis ``texts.PROFILE_XAXIS``,
"Temperature [°C]"; v2: round brackets). v2's profile.js draws y as
``draw.depth_sign * depth`` (T8; without the field -1: v2's negative-down axis); the template
here sets ``depth_sign`` to +1 (``DEPTH_SIGN``), so the y values are the store's positive
``depths``. The hover text shows the store's ``labels`` (profile.js puts them in
customdata): here ``depth_label`` of each depth, "0.10 m", not v2's series labels
("-0.10 m"). The store's other fields are v2's.
"""
from __future__ import annotations

from v2 import figures
from v2 import profile as v2_profile

from .. import texts
from . import DEPTH_PAD, common_depth
from .style import PROFILE_STYLE, PlotStyle

PROFILE_HEIGHT = PROFILE_STYLE.height
DEPTH_SIGN = 1              # draw.depth_sign: profile.js draws y = DEPTH_SIGN * depth (v2: -1)

has_profile = v2_profile.has_profile
last_day = v2_profile.last_day
slider_marks = v2_profile.slider_marks
day_number = v2_profile.day_number


def depth_range(store_: dict, depth_max: float | None = None) -> list:
    """The depth axis' range: ``[DEPTH_PAD * d, 0]`` (reversed: depth increases downwards,
    as the trumpet's), ``d`` the deeper of the store's ``depth_max`` and ``depth_max`` (1 m
    without either, as v2)."""
    d = common_depth(store_.get("depth_max"), depth_max) or 1.0
    return [DEPTH_PAD * d, 0]


def depth_label(depth: float) -> str:
    """The hover label of a depth (m, positive down): ``texts.PROFILE_DEPTH_LABEL``, "0.10 m"."""
    return texts.PROFILE_DEPTH_LABEL.format(depth=abs(float(depth)))     # abs: no "-0.00 m"


def spec(store_: dict, revision: str, depth_max: float | None = None,
         style: PlotStyle = PROFILE_STYLE) -> dict:
    """``figures.profile_spec``: the layout, traces and texts the browser draws with, plus
    ``"depth_sign"`` ``DEPTH_SIGN`` (profile.js draws positive depths); the layout's height,
    margins and fonts from ``style`` (default ``PROFILE_STYLE``; T8), the axis titles
    ``texts.PROFILE_XAXIS`` and ``texts.PROFILE_YAXIS`` and the (reversed, positive) depth
    range ``depth_range(store_, depth_max)``."""
    out = figures.profile_spec(store_, revision)
    layout = out["layout"]
    xaxis = dict(layout["xaxis"], **style.axis_fonts(texts.PROFILE_XAXIS))
    yaxis = dict(layout["yaxis"], **style.axis_fonts(texts.PROFILE_YAXIS), range=depth_range(store_, depth_max))
    legend = dict(layout["legend"], **style.legend_fonts())
    out["layout"] = dict(layout, **style.layout(), xaxis=xaxis, yaxis=yaxis, legend=legend)
    out["depth_sign"] = DEPTH_SIGN
    return out


def store(selected: list, scope, revision=None, changes=None, source=None, depth_max=None) -> dict:
    """The profile store of a ground temperature selection (``api_client.Selected`` with a
    DailySeries each, shallow to deep, as ``api_client.ground_temperature`` returns them),
    with the drawing template (``"draw"``), the logger change lines (``"shapes"``) and
    ``"source"``, as the v2 page's profile store. ``scope`` identifies the data (v2: the
    logger value; v3: e.g. the installation and logger), ``revision`` the uirevision
    (default: ``str(scope)``), ``depth_max`` the depth the axis reaches at least (``spec``).
    ``"labels"`` are the depths' ``depth_label`` (the hover text), not v2's series labels.
    Without data: ``v2.profile.empty(scope)``."""
    out = v2_profile.store_data(selected, scope)
    if v2_profile.has_profile(out):
        out["labels"] = [depth_label(d) for d in out["depths"]]
        out["draw"] = spec(out, revision if revision is not None else str(scope), depth_max)
        out["shapes"] = figures.change_shapes(changes)
        out["source"] = source
    return out
