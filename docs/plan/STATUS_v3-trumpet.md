# Status: v3 trumpet card as in the TSP app

Plan: [PLAN_v3-trumpet.md](PLAN_v3-trumpet.md). Branch: `agent-v3-trumpet`.

## Now
T4 (rest: browser check, README v3 notes, roadmap R16 (d) done), then T5. T9 checked in dev by you 2026-12-09. Approved 2026-12-06. The worktree `../webapp_nukissiorfiit-trumpet` is gone; the branch is checked out in the main checkout (served live by the dev container).

## Done
- T1 2026-12-06: the trumpet loads its own /daily (installation=, whole record, logger choice) after the tab's load, through a clientside gate (the tab store is never uploaded) and stores outside the tab content; all years with data; 435 unit tests (commit below)
- T2 2026-12-06: TSP year slider (incomplete years greyed), label with coverage, Means / Daily extremes switch, "Show values" folds (trumpet: TSP table; profile: day values plus annual min/max with the envelope; html tables built in the browser), profile and trumpet side by side from xl, plots 600 px tall, max 750 px wide (v2 profile stays 460); 446 unit tests
- T3 2026-12-06: grey year band in the time series (named shapes; one clientside callback draws the band and the profile day marker from the time series view store, the year slider and the profile day, so both survive every redraw; band cut to the data extent, not over the comparison row); this also fixes R16 (b), the day marker lost after a comparison pick; 452 unit tests, full suite 468; headless Edge check against the stub API
- T4 (part) 2026-12-06: independent review, 5 findings fixed (`ccad767`); 459 unit tests, full suite 475
- T6 2026-12-06: plot boxes aligned side by side (fixed slider-row height, margins t70/b20, common depth range from the station model, ×1.05), profile day steps −30 d ‹ › +30 d, info lines and button rows below the plots, trumpet info line with its data (installation · loggers, joined by depth · record days · year, mode, coverage); 465 unit tests, full suite 481; headless Edge: boxes equal at 1500 and 1250 px
- T7 2026-12-06: v3 profile axis titles in [], positive depths (reversed axis, the v3 draw flips the sign of y from v2's profile.js, labels "0.10 m" in hover, table positive); v2 unchanged; 467 unit tests
- T8 2026-12-06: `app/v3/plots/style.py` PlotStyle (height, aspect, margins, tick/title/legend fonts), PROFILE_STYLE and TRUMPET_STYLE from one base, SCALE 0.75 (450 x 562 px), fonts unchanged; profile.js reads draw.depth_sign (v2 unchanged); tests/run.sh fix (here-string over 64 KB hung in Git Bash); unit 474, full suite 490
- T9 2026-12-07: Full window per installation (overlap of the period with the installation's data range from station_model firsts/lasts; >= 1 year: its last year; < 1 year: only the overlap requested, axis one year from its first day, capped at the period end; none: no request); also the Recording devices tab (device range); zoom clipped to the data; a kept zoom without data is dropped; Daily unchanged; unit 499, full suite 515. Checked in dev by you 2026-12-09 (M9/SIS2024-03 short window, mouse zoom and autoscale back to the one-year axis, long-record tab, kept zoom across Daily/Full, Recording devices); the no-overlap case could not be set up in dev (the period picker allows only dates within the data range), covered by unit tests only

## Open questions

## Notes for the next session
- T1 notes: the trumpet also loads after a failed tab load (it only needs a logger); a retry after an error comes on the next revisit, tab load or pick; each mast change makes one no-op loader call per borehole tab (no API request); the info line now says "daily, for the profile". Not checked in a browser yet (T4).
- T2 notes: year and mode are kept in a view store outside the tab content (trumpet.view_id) and survive picks and revisits; a new load resets the year to the default and keeps the mode. One flaky run of `v2_page` warm-up (max_in_flight 2 != 1), passed on rerun: timing-dependent, not touched by this work. Not in a browser yet: slider marks style, single-year slider, sizes (T4).
- T3 notes: pre-existing (also before T3): a programmatic Plotly.relayout zoom in Full mode snaps back to the loaded window once the refetch lands; check a real mouse zoom. Not seen visually: the band label next to the logger-change labels at the top. The stub fixture has one year only.
- Decisions of 2026-12-06: the trumpet requests its own data, as the last request of the tab; TSP slider with greyed
  incomplete years and the "incomplete: N % of the days" label; the grey year band in the time series; the
  Means / Daily extremes switch; profile and trumpet side by side when wide, stacked when narrow, plots near square
  (height/width 0.8–1.2); the table folded under the trumpet ("Show values"), no page switch; the profile gets the
  same fold (2026-12-06).
- Release: banner (`agent-fixes` `85607f1`) and trumpet together as 2026.6.1; 2026.6 (tagged, built, pinned in
  dtu_sus_web_server `2a63b70`, not published or pushed) stays an undeployed tag.
- Review of T1-T3 (2026-12-06), fixed in `ccad767` (refetch, not restore, for A-B-A: safe whatever order the answers land in; `station_model` devices carry "firsts" per installation from the metadata, no extra request): (1) important: logger A -> B -> A while B's trumpet load is in flight leaves the card on "Loading the data..." (gate's "kept" ignores a pending load for another key); (2) no trumpet fetch after a failed tab load (store.error); (3) first_day: the installation's own first day if the metadata has it, no fallback to `last`; (4) Python references: json.dumps(key, separators=(",", ":")) to match JS; (5) band: one-day tolerance at the end of the data before treating a year as cut.
