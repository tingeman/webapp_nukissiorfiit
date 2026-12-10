# Plan: v3 trumpet card as in the TSP app

Status: **approved (2026-12-06)**. Roadmap: R16 (d), follow-up of R13. Branch: `agent-v3-trumpet` (from `agent-fixes`, which
holds the banner change `85607f1`, so both ship together as 2026.6.1).

## Goal
1. The trumpet card loads its own daily data: the installation's whole record for the selected logger choice, independent
   of the period, Daily/Full and zoom. Its request is the last one of a borehole tab, so the cards above draw first.
2. TSP controls: a year slider over every hydrological year with data, incomplete years greyed, the latest complete year
   by default (else the latest), and a label "2023–2024 · incomplete: 86 % of the days". No "needs a whole year" note.
3. A Means / Daily extremes switch (TSP's `mode`).
4. A grey band in the borehole time series marks the selected trumpet year and follows the slider.
5. Layout: the profile and the trumpet cards side by side on wide windows, stacked on narrow ones; each plot close to
   square (height/width about 0.8 to 1.2), not stretched to the page width. The trumpet's per-depth table is folded
   under its plot ("Show values"); the profile gets the same fold with the selected day's values per depth.

## Current state
- `app/v3/cards/trumpet.py`: trumpets from the tab's daily data (`store_part`), only years wholly within the loaded
  range (`whole_years`), a dropdown, one precomputed figure per year drawn in the browser; means only, no table.
- `app/v3/plots/trumpet.py`: `trumpet_figure`, `legend_title`, `coverage_text`, `year_band` (unused) ported from
  webapp_grl_tsp `app/figures.py`; computation `app/v2/trumpet.py` = webapp_grl_tsp `app/trumpet.py` unchanged.
- webapp_grl_tsp reference: `app/callbacks.py` (`year_marks`, `year_label`, `trumpet_table`, `draw_year`),
  `app/layout.py` (`trumpet_section`), `app/figures.py` (`year_band`), `app/texts.py` (`YEAR_INCOMPLETE`, table texts).
- Sizes: TSP trumpet 600 px tall, 7/12 of the container: height/width ≈ 0.82 (≥ 1400 px window), 0.96, 1.15, then
  full width below 992 px. v3 profile 460 px (`v2.figures.PROFILE_HEIGHT`), full width.

## Design notes
- **Own fetch, last.** A server callback of the trumpet card, triggered by the tab's data store (so after the tab's own
  load has landed): if its own store's key (scope, logger choice) differs, it requests `/daily` with `installation=`
  (narrowed to the logger when one is selected, as the tab's daily fetch) from the installation's first measurement
  (the earliest `first` of its loggers in the station model) to today, in the client's usual daily chunks. It computes
  `all_trumpets` and stores, per year and mode, the figure, the label and the table rows. The store sits with the tab
  stores (outside the tab content), so a revisit or a period/Daily/Full/zoom change makes no request; a logger or
  mast change does. The gate/pending pattern of `data.py` applies where a tab switch could re-trigger the call.
- **API effect:** per borehole tab and logger choice, one extra `/daily` request set over the installation's record
  (the Nukissiorfiit boreholes start in 2024: one or two chunks, ~0.1 s each on dev), not repeated for period, mode
  or zoom changes. `/daily` with `installation=` is fast (R14 concerned `/raw`).
- **Drawing in the browser** as now: the slider and the mode switch pick a precomputed figure (two modes × a few
  years, a few KB each); the label and table come from the same store.
- **Year band:** a named shape (e.g. `name: "trumpet-year"`) on the time series figure, patched by name in the browser
  (the profile card patches other shapes on the same figure: don't use shape indices); it must survive the time
  series redraws (Daily/Full, zoom refetch, comparison row) by being re-applied from the trumpet's selected year.
- **Layout:** one row holding the profile and trumpet cards, `xs=12, xl=6`. Plot height 600 px for both (the profile
  goes from 460 to 600 in v3 only) and a max width so the ratio stays ≥ 0.8 (≈ 750 px); on narrow windows the width
  shrinks with the window (taller than wide), as in the TSP app.

## Assumptions
- A1: the trumpet follows the mast and logger choice (All loggers: the joined record), not the period, Daily/Full or zoom.
- A2: "Show values" is a fold (`html.Details`) under the trumpet plot, closed by default, with TSP's table (depth,
  max, min, mean, valid days) of the selected year and mode.
- A3: the band uses TSP's colour (`ACCENT_BAND`) and label (`2023–2024` at the top).
- A4: the profile card is unchanged apart from its height, its place in the row and its "Show values" fold: the
  selected day per depth (depth, mean, min, max), plus the annual min and max when the envelope shows them;
  it follows the day slider in the browser (no request).
- A5: approving this plan approves the release steps in T5 (fast-forward `develop/main`, tag `2026.6.1`, build,
  pin; publishing as far as the share is reachable). Pushing and deploying stay with you.

## Tasks
### T1. Trumpet data: own fetch after the tab load
- Files: `app/v3/cards/trumpet.py`, `app/v3/cards/data.py` (store id, if shared helpers are needed), `app/v3/layout.py`
  (`tab_stores`), `app/v2/api_client.py` (only if a helper for the installation's first date is missing), tests
  (`tests/unit/test_v3_borehole.py`, `test_v3_wiring.py`).
- Acceptance: one `/daily` request set with `installation=` over the whole record, issued after the tab's load; none
  for period, Daily/Full, zoom changes or a tab revisit; a new one for a logger or mast change; errors show in the card.
- Validation: unit tests (fake API request log and order), the wiring test.
- Agent: implementer.

### T2. Trumpet card UI: slider, label, mode switch, folded table, size; profile and trumpet side by side
- Files: `app/v3/cards/trumpet.py`, `app/v3/plots/trumpet.py`, `app/v3/texts.py`, `app/v3/tabs.py` or
  `app/v3/callbacks.py` (the row of the two cards), `app/v3/cards/gt_profile.py` (height), `app/v3/assets/v3.css`, tests.
- Acceptance: as Goal 2, 3, 5; years with any data, incomplete greyed; default = latest complete else latest; both
  folds (trumpet, profile) closed by default and following their slider.
- Validation: unit tests; headless Edge check of the sizes at 1500, 1250, 1000, 800 and 450 px windows.
- Agent: implementer (after T1: same files).

### T3. Year band in the borehole time series
- Files: `app/v3/cards/gt_timeseries.py`, `app/v3/cards/trumpet.py`, `app/v3/plots/trumpet.py`, tests.
- Acceptance: the band shows the selected year, moves with the slider, survives Daily/Full, zoom and comparison picks,
  and doesn't disturb the profile's day marker.
- Validation: unit tests; headless Edge check.
- Agent: implementer (after T2).

### T4. Review, browser check, docs
- Independent review of the diff; headless Edge against the stub API (and the dev backend if running); README v3 notes,
  roadmap R16 (d) done.
- Agent: orchestrator.

### T6. Layout fixes after the dev check (2026-12-06)
- Your feedback: the plot areas of the profile and the trumpet must line up (now only cards, sliders and button rows do); the profile gets day step buttons; the info texts and the button rows go below the plots so the plots sit as high as possible; the sliders stay on top.
- Card order (both): title, slider (profile: flanked by step buttons "−30 d", "‹", "›", "+30 d"), plot, info line, button row (envelope / Means-Extremes), "Show values" fold.
- Alignment: the block above the plots has the same height in both cards; both plots use the same margins (top, bottom) and the same depth range (the deeper of the two, same padding), so the plot boxes and the depths line up side by side.
- Info lines: the profile keeps its text ("Daily mean of …"); the trumpet gets one too ("Hydrological year 2023–2024 (1 August to 31 July), daily means" or "daily extremes", plus "· incomplete: N % of the days"), replacing the label under its slider.
- Agent: implementer. Validation: unit tests, full suite, headless Edge (stub API) screenshots at 1500 and 1000 px.

### T7. Profile axis titles and depths (2026-12-06)
- Your decisions after the second look: axis titles with [] ("Temperature [°C]", "Depth [m]"), depths positive in the tick labels (reversed axis as the trumpet; hover and table positive too). v3 only. A settings dialog per card goes to roadmap R17, after 2026.6.1.
- Agent: implementer.

### T8. Plot style settings, smaller plots, tidier depth sign (2026-12-06)
- Your decisions: profile and trumpet plots at about 75 % of their T6 size (aspect kept), fonts unchanged; one settings class (`PlotStyle`) with an instance per plot type (size, aspect, margins, tick label, axis title and legend font sizes), the profile and trumpet instances sharing a base so they stay aligned; v2's `profile.js` reads an optional depth sign (default -1: v2 unchanged), v3 sets +1 and drops its sign flip.
- Agent: implementer.

### T9. Full mode window per installation (2026-12-07)
- Found in dev: NUKI-SIS-M9, All loggers, Full: the window is the last year of the station's period (2025-11-19 to 2026-11-18), but borehole SIS2024-03 has data only 2024-09-16 to 2025-02-11, so its cards show no data.
- Your decision: Full uses the overlap of the chosen period with the installation's own data range (first/last measurement of its series, from the metadata the page has; commissioning dates only as fallback). If that overlap is a year or more: the last year of it. If shorter: the x axis runs from the overlap's first day to one year later (data left-justified, so it reads as old data), but not past the period's end (then the axis ends there and starts a year earlier, at the earliest at the period's start: as implemented, noted in the T4 review), and only the overlap is requested. Daily keeps the chosen period (tabs share the time axis). The info line says when the window was shifted. No extra API requests.
- Agent: implementer.

### T5. Release 2026.6.1 (banner and trumpet)
- Fast-forward `develop/main`, full suite, tag `2026.6.1`, `build_image.sh`, publish if the share is reachable, pin in
  dtu_sus_web_server `releases.yml` (replacing the unpublished 2026.6), update `USER_STEPS_release-2026-6.md` to 2026.6.1 (now `USER_STEPS_release-2026-6-1.md`).
- Agent: orchestrator; then your steps (publish if needed, push, deploy, checks).

## Out of scope
- A page-level "show tables" switch.
- Trumpets on the v2 page.
- Reverting the R14 workarounds (separate, after monitoring_db 2026.10.1 is deployed).
