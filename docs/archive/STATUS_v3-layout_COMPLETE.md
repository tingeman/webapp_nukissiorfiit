# Status: v3 page layout (installation tabs, modular plot cards)

Plan: [PLAN_v3-layout_COMPLETE.md](PLAN_v3-layout_COMPLETE.md). Branch: `agent-v3-layout`.

## Now
Complete 2026-12-05. T11 done: you tried v3 on the dev backend (Full mode fast after the R14 workaround). Released in 2026.6 at `/app/nuki/v3/`, unlinked, `noindex`; 2026.6 was never deployed, replaced by 2026.6.1 (your steps: [USER_STEPS_release-2026-6-1.md](USER_STEPS_release-2026-6-1_COMPLETE.md)). Deferred items: roadmap R14 (v3 side), R15, R16.

## Done
- T1 2026-12-05: fixtures and fake API with installations, roles, installation selector, filters (`ac38d7c`)
- T4 2026-12-05: v3 plot builders, trumpet port; ran in parallel with T1. `cards/__init__.py` (card interface) moves to T5 (`dd1ebcf`)
- T2 2026-12-05: api_client `station_model`, `installation_daily/raw`, `filtered_daily/raw`, `split_by_logger` (`160db86`)
- T3 2026-12-05: v3 skeleton at /app/nuki/v3/ (second Dash app, one shared client, v2 control helpers moved to module level, /app/nuki/v3 → 301 to the slash; card interface in `app/v3/cards/__init__.py`) (`584674a`)
- T5 2026-12-05: borehole cards (time series, profile, trumpet) and shared tab-data loading `app/v3/cards/data.py` (`afa0d8c`)
- T9 2026-12-05: station download card, v2 download reused; ran in parallel with T5 (`ec667b4`)
- T6, T7 2026-12-05: mast/generic tab (`generic_lines`) and Recording devices tab (picker, one filtered request per chunk); one commit since they ran in parallel on shared files (`633aac1`)
- T8 2026-12-05: comparison picker; the overlay row is built on the server from the picks only and composed with the stored figure in the browser (upload ~8 kB, answer ~42 kB per pick) (`2f33955`)
- T10 2026-12-05: docs (`2538537`); independent review (7 findings) plus 2 browser-only wiring bugs found in headless Edge (no tab loaded), all fixed; wiring test emulating the renderer (`5fabac3`)
- T11 2026-12-05: you tried v3 on the dev backend; `noindex` added (`97f9ebf`); plan archived, deferred items to roadmap R14-R16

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
- T5 not checked in a browser: clientside drawing order (profile day marker after the time series copy), the double spinner. The trumpet in Full mode almost always shows the "needs a whole year" note (Full range ≤ 1 year). Control changes rebuild the tab content (slider and envelope reset; zoom is kept across Daily/Full).
- T7 follow-up (T10 or later): let `show_tab` pass the station's devices and the last picked device into the request and the card layout; the picker is then filled at render time, the pick survives a logger change, and the loader skip goes away. Today: picking A, B, A refetches A; the picker lists all devices even with a single logger.
- Mast heading/picker prefix is just "Mast" (fine with one mast per station; ambiguous with two).
- T8 open: a recomposition after a pick drops the profile day marker until the slider moves; a pick made during a load is overwritten by the load; the picker is empty while loading; one extra server round trip (no API request) per store change; the comparison legend is now inside the row (1.09 offset cut labels off).
- Browser checks: headless Edge over CDP (a node script driving msedge with --remote-debugging-port) against the stub API preview found what unit tests can't (Dash renderer callback resolution). Not yet checked in a browser: switching tabs during a slow load (the gate's pending mark), late pick answers, pick errors.
- A pick made in the instant before a controls change is replaced by the load's picks (consistent, documented in compare.py).
- 2026-12-05 after T10: Full mode was ~10x slower than v2 on the dev backend: `/raw?installation=` takes ~9 s against 0.3 s per device (API side, roadmap R14). v3 now requests `/raw` per device and keeps the installation's columns (user decision); measured Daily→Full 0.95 s (v2 0.75 s). Revert to one `installation=` request once R14 is fixed in monitoring_db.
- Real-data check without secrets: run the image with an env file holding only `BACKEND_API_BASE_URL=http://host.docker.internal:8099` (the local dev monitoring_db), then time with the headless Edge CDP script.
- 2026-12-05: R14 fixed in monitoring_db (`0130f36`, fast-forwarded onto its `develop/main`, not deployed): measurement queries filter by the selected timeseries ids, no joins; `installation=` /raw 11.9 s → 0.23 s, narrow windows 5.1 s → 0.14 s. Once deployed, v3 can go back to one `installation=` /raw request per tab and drop the per-device and unclipped-chunk workarounds.
