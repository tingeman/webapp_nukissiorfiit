# Status: v3 page layout (installation tabs, modular plot cards)

Plan: [PLAN_v3-layout.md](PLAN_v3-layout.md). Branch: `agent-v3-layout`.

## Now
T5 (borehole cards) and T9 (download card) in parallel (implementer); then T6 + T7 in parallel, then T8.

## Done
- T1 2026-12-05: fixtures and fake API with installations, roles, installation selector, filters (`ac38d7c`)
- T4 2026-12-05: v3 plot builders, trumpet port; ran in parallel with T1. `cards/__init__.py` (card interface) moves to T5 (`dd1ebcf`)
- T2 2026-12-05: api_client `station_model`, `installation_daily/raw`, `filtered_daily/raw`, `split_by_logger` (`160db86`)
- T3 2026-12-05: v3 skeleton at /app/nuki/v3/ (second Dash app, one shared client, v2 control helpers moved to module level, /app/nuki/v3 → 301 to the slash; card interface in `app/v3/cards/__init__.py`) (`584674a`)

## Open questions

## Notes for the next session
- The API lists installations by identifier (mast first): v3 orders tabs itself.
- `lines.figure` draws min/max bands in daily mode (on by default); `timeseries.figure` keeps v2's look (no band). Check the right-hand axis legend offset (1.09) visually in T8.
- The trumpet card needs daily data; in Full mode it needs the daily fetch (T5).
- Decisions of 2026-12-05:
  - One page: the existing controls on top, installation tabs below them.
  - Health and unattached sensors go in one "Recording devices" tab.
  - Download is a station-level card below the tabs.
  - The comparison axis follows Daily/Full and the zoom refetch. It appears only while series are picked, through a "Compare with…" dropdown in the time series card (no toggle).
  - The page is served at `/app/nuki/v3/`, unlinked, with an under-construction banner.
- T2 choices (accepted): device sensors = sensors without an installation, whatever their role (as the plan's Assumptions say); picker items fetch with `installation` too (both M9 boreholes have GroundTemp01..03); picker units come from a fixed table (`SERIES_LABELS`; v2 metadata has no units); depth labels "-0.10 m" as v2; devices without measurements are left out; in installation mode the logger-change time is the first measurement within that installation.
- v3 links v2's Bootstrap and style.css from /app/nuki/assets/ (no copies); move the files when v3 replaces v2. The profile slider's tooltip JS is in v2's `assets/profile.js` too.
