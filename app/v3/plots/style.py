"""Plot style settings of the v3 page (PLAN_v3-trumpet.md T8): size, margins and font sizes per
plot type, in one place.

``PlotStyle`` (frozen) holds what a figure and its dcc.Graph need besides the data:

    height       px: the figure's height and the graph's CSS height
    aspect       height / width at the graph's max width (``max_width = height / aspect``); a
                 narrower card makes the plot narrower (taller than wide), never wider
    margin       ``Margin(l, r, t, b)``, px: room for the tick labels and axis titles
    tick_font    px: the tick labels
    title_font   px: the axis titles
    legend_font  px: the legend items
    legend_title_font  px: the legend's title (the trumpet's: hole, period, ALT, ...)

and helpers that apply it: ``layout()`` (height and margin of a figure layout),
``axis_fonts(title)`` (an axis' ``tickfont`` and ``title`` with its font), ``legend_fonts(title)``
(a legend's ``font`` and, with a title, its ``title``), ``graph_style()`` (the dcc.Graph's CSS
height and max width, left-aligned in its card).

Instances
---------
``SQUARE_BASE`` is the near-square plot (T2) of the profile and the trumpet, which sit side by
side (T6): their axes boxes must start and end at the same height, so ``PROFILE_STYLE`` and
``TRUMPET_STYLE`` are derived from it and keep its ``height``, ``aspect`` and ``margin`` (the
tests check); only fonts may differ per plot type (the profile's legend is 12 px, v2's; the
trumpet's 13, webapp_grl_tsp's). The margins are the trumpet's (webapp_grl_tsp): ``t`` holds the
x axis on top (tick labels and title), ``l`` the depth tick labels and title.

The font sizes are those the figures had before T8 (v2's and webapp_grl_tsp's layout font,
13 px; Plotly draws tick labels in the layout font and axis titles 1.2 times larger, 16 px),
now set explicitly.

How to try other sizes and fonts
--------------------------------
- Size of the profile and trumpet: ``SCALE`` (1.0 is T6's 600 px tall, 750 px wide; T8: 0.75,
  450 px, 562 px). It scales ``BASE_HEIGHT`` and so the max width; fonts and margins are px and
  stay (check that the tick labels and titles still fit the margins at a much smaller scale).
- Shape: ``SQUARE_BASE``'s ``aspect`` (0.8: 4:5, wider than tall at the max width).
- Fonts of both: ``SQUARE_BASE``'s ``tick_font``, ``title_font``, ...; of one plot type only:
  the ``replace(...)`` of ``PROFILE_STYLE`` or ``TRUMPET_STYLE`` (fonts only, else they no
  longer line up).
- The builders take the style as an argument (``v3.plots.profile.spec(..., style=)``,
  ``v3.plots.trumpet.trumpet_figure(..., style=)``), defaulting to these instances; roadmap
  R17 (a settings dialog per card, later) is meant to pass a card's own instance, e.g.
  ``replace(PROFILE_STYLE, tick_font=15)``, without changing these defaults.

Not yet here (follow-up): the time series and line panels (``v2.figures``' row heights and
fonts) have no instance; their sizes depend on the number of rows.
"""
from __future__ import annotations

from dataclasses import dataclass, replace


@dataclass(frozen=True)
class Margin:
    """A figure's margins, px."""
    l: int    # noqa: E741  (Plotly's name)
    r: int
    t: int
    b: int

    def as_dict(self) -> dict:
        return {"l": self.l, "r": self.r, "t": self.t, "b": self.b}


@dataclass(frozen=True)
class PlotStyle:
    """Size, margins and font sizes of one plot type (see the module docstring)."""
    height: int
    aspect: float
    margin: Margin
    tick_font: int
    title_font: int
    legend_font: int
    legend_title_font: int

    @property
    def max_width(self) -> int:
        """The graph's max width, px: ``height / aspect``, rounded."""
        return round(self.height / self.aspect)

    def scaled(self, scale: float) -> "PlotStyle":
        """This style with the height (and so the max width) times ``scale``; fonts and margins
        unchanged."""
        return replace(self, height=round(self.height * scale))

    def layout(self) -> dict:
        """The figure layout's ``height`` and ``margin``."""
        return {"height": self.height, "margin": self.margin.as_dict()}

    def axis_fonts(self, title: str) -> dict:
        """An axis' ``tickfont`` and ``title`` (text ``title``, ``title_font``): merge into the
        axis dict."""
        return {"tickfont": {"size": self.tick_font},
                "title": {"text": title, "font": {"size": self.title_font}}}

    def legend_fonts(self, title: str | None = None) -> dict:
        """A legend's ``font`` and, with ``title``, its ``title`` (``legend_title_font``): merge
        into the legend dict."""
        out = {"font": {"size": self.legend_font}}
        if title is not None:
            out["title"] = {"text": title, "font": {"size": self.legend_title_font}}
        return out

    def graph_style(self) -> dict:
        """The dcc.Graph's style: its height (explicit: it may be created inside a hidden body)
        and max width; left-aligned in its card."""
        return {"height": f"{self.height}px", "maxWidth": f"{self.max_width}px"}


BASE_HEIGHT = 600       # px at SCALE 1.0 (PLAN_v3-trumpet.md T2, T6)
SCALE = 0.75            # T8: the profile and the trumpet at 75 % of T6's size

SQUARE_BASE = PlotStyle(
    height=BASE_HEIGHT, aspect=0.8,                     # 600 x 750 at SCALE 1.0
    margin=Margin(l=70, r=20, t=70, b=20),              # webapp_grl_tsp's trumpet margin
    tick_font=13, title_font=16, legend_font=13, legend_title_font=13,
).scaled(SCALE)

PROFILE_STYLE = replace(SQUARE_BASE, legend_font=12)    # v2's profile legend
TRUMPET_STYLE = SQUARE_BASE                             # webapp_grl_tsp's fonts
