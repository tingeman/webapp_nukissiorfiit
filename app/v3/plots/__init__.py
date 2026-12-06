"""Pure figure builders of the v3 page (docs/archive/PLAN_v3-layout_COMPLETE.md, T4).

Contract of every builder module here:

- **Pure**: no Dash callbacks, no HTTP, no Flask, no global state. The same input gives the
  same figure, so the card components (``v3.cards``, T5-T9) and the tests can call them freely.
- **Input**: plain data as the v2 modules produce it: ``api_client.Selected`` items and the
  ``series`` dicts of ``DailyResult``/``RawResult`` (key -> DailySeries / RawSeries, also the
  joined series of ``join.join``), ``figures.Row`` lists, ``trumpet.trumpet()`` dicts and the
  ``profile.store_data()`` store; plus options (mode "daily"/"raw", window, revision).
- **Output**: a ``plotly.graph_objects.Figure`` (or, for the profile, the figure dict/store the
  browser draws), with the same conventions as v2: every data trace's ``meta`` is its API
  column key, and the builders that wrap ``figures.data_figure`` return its
  ``(figure, trace keys, bin seconds)`` triple (a key of None marks a trace the zoom's Patch
  leaves alone).
- **Reuse, don't copy**: drawing rules that exist in ``v2.figures``, ``v2.profile`` and
  ``v2.trumpet`` are imported, not duplicated; the modules here add only what v3 needs on top.

    timeseries   rows with linked x, plus an optional comparison row (0-2 series)
    lines        generic line panels (one per unit group) for masts and recording devices
    profile      the ground temperature profile store (v2 profile/figures)
    trumpet      the annual trumpet figure (ported from webapp_grl_tsp)
    style        the plot style settings (size, margins, fonts) per plot type

Size of the near-square plots (the profile and the trumpet, PLAN_v3-trumpet.md T2, T8): their
``style.PlotStyle`` instances ``style.PROFILE_STYLE`` and ``style.TRUMPET_STYLE`` (450 px tall,
at most 562 px wide since T8: ``style.SCALE`` 0.75 of T6's 600 x 750); on a narrower card the
width shrinks with it and the height stays (taller than wide, as in the webapp_grl_tsp app).
The cards give the graph both (``PlotStyle.graph_style``).

Aligned side by side (PLAN_v3-trumpet.md T6): the two plots' axes boxes start and end at the
same height and a depth sits at the same height in both. So both figures have the same
height and the same margins (both styles derive from ``style.SQUARE_BASE`` and keep its
height, aspect and margin: the trumpet's, ported from webapp_grl_tsp; both draw the x axis on
top with its title inside the top margin; their legends and annotations sit inside the axes
box, and no axis has ``automargin``, so nothing pushes the box), and the same depth axis:
positive depths, increasing downwards (both ranges ``[d, 0]``, reversed; T7: the profile no
longer draws v2's negative-down axis), ``d`` ``DEPTH_PAD`` times the deeper of the two depths.
The common depth is ``v3.cards.data.installation_depth`` of the station model (the
installation's deepest ground temperature sensor with data), which both cards get with their
request, or the card's own data when deeper (``common_depth``). The blocks above the plots
(title, slider row) have the same height by CSS (``.nuki-v3-slider-row``, v3/assets/v3.css).
"""

DEPTH_PAD = 1.05            # the depth axis' extent beyond the deepest depth (= trumpet_figure's)


def common_depth(*depths) -> float | None:
    """The deepest of ``depths`` (m, positive down; None values left out), None if none."""
    known = [float(d) for d in depths if d is not None]
    return max(known) if known else None
