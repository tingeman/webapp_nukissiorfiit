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
"""
