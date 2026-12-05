# Roadmap: webapp_nuki

Planned work for the app. Each item says where it came from.

## Ongoing

| Plan | Items | State |
|---|---|---|
| v3 page layout ([PLAN](plan/PLAN_v3-layout.md), [STATUS](plan/STATUS_v3-layout.md)) | R13 (touches R10) | Approved 2026-12-05, in progress |

The cleanup (R3, R9, R12) is done on `agent-cleanup` and goes out with the next release. Open: R4, R6, R7, R8, R10, R11.

## Phase 1: API v2 (PLAN_api-v2, done: deployed in 2026.2, 2026-11-15; archived)

| # | Item | Why | Source |
|---|---|---|---|
| R1 | **Do not retry HTTP 504.** `_build_session` (`app/db_connector.py:31-45`) retries `status_forcelist=[504]` up to `BACKEND_API_MAX_RETRIES` times (default 2). A 504 from the API is its 20 s statement timeout (`QUERY_TIMEOUT`), so the same expensive query runs up to three times: about 60 s of database work for one click, and longer than nginx's 60 s proxy timeout on sus-parcweb01. Keep retries for connection errors only; show the timeout message at once. | Load on the database host, user-visible 503s | `dtu_sus_web_server/docs/plan/PLAN_capacity-tuning.md`, F5 and T7 (2026-11-14) |
| R2 | **Move from API v1 to v2 and bound each request.** Today each dashboard update makes up to 5 **sequential** v1 requests (`/metadata`, `/measurements`, `app/db_connector.py:147-204`), each for the whole selected range in one request. v1 builds JSON rows in Python on the API side and its responses are about 5x larger than v2's columnar ones (`dtu_sus_monitoring_db/docs/read_api.md`). For v2: use `/api/v2/measurements/daily` for long ranges and `/raw` for short ones (as the GRL TSP app does), split long ranges into chunks, run independent requests in parallel with a small cap (the TSP app uses `MDB_API_MAX_PARALLEL`, planned value 2), and send `Accept-Encoding: gzip`. Consider threaded gunicorn workers (`--worker-class gthread --threads 4`, as webapp_grl_tsp) once requests are I/O-bound waits (now R4). Phase 1 uses `/raw` only (decision 2026-11-15); `/daily` comes with R5. | Response time for users, load on the monitoring_db API (4 workers shared by all apps) | `dtu_sus_web_server/docs/plan/PLAN_capacity-tuning.md`, F5 (2026-11-14) |

Reference implementation for R2: `webapp_grl_tsp` (`app/api_client.py`: chunked, parallel, error
mapping; `app/rawseries.py`: raw data thinned for plotting).

## Phase 2: page aligned with webapp_grl_tsp (PLAN_api-v2, tasks T7-T15; done: deployed in 2026.3 at `/app/nuki/v2/` 2026-11-15, at `/app/nuki/` since 2026.5, 2026-12-04; archived)

| # | Item | Why | Source |
|---|---|---|---|
| R5 | **TSP-style page for the Nukissiorfiit stations.** Module split (layout/callbacks/figures/texts); Daily/Full switch (`/daily` overview, `/raw` thinned and refetched for the zoom window); all sensor groups in one figure with **linked x axes** (zoom and pan apply to all); inclination angles in separate rows with their own scales; heading and sensor temperature panels; ground temperature **profile** for one day (daily mean against depth, min/max band) with a **day slider**; "All loggers" view of a mast; loading indicator; date limits from metadata; fix or drop the table. | Same user experience as the TSP app; less API load in the default view | You (2026-11-15); README TODO list (depth graph with slider, linked zoom, inclination in 3 linked axes, table without timestamps, "working on it" indicator, end date / session persistence) |

## Phase 3 and later

| # | Item | Why | Source |
|---|---|---|---|
| ~~R3~~ | **Done 2026-12-05** (cleanup plan, branch `agent-cleanup`, not yet released). ~~**Remove legacy code** as its own change: `app/django_integration/`, `app/influx_test.py` (`app/mdb_test.py`, `app/validate_release_stage_c.py` and `app/db_connector.py` were removed with 2026.5), `submit_to_influxdb.py`, the `influxdb_client` import in `app.py`, the required `INFLUXDB_*` settings in `config.py` (and then in the template and, at a later deploy, in the production env file in dtu_sus_web_server), and the `mdb-postgres` env files.~~ | Dead code, an unused secret in production | README TODO, `CROSS_REPO_DEV_README.md` TODOs, CLAUDE.md |
| R4 | **Threaded gunicorn workers.** `--worker-class gthread --threads N` once callbacks only wait for the API. Size it against the API: with `BACKEND_API_MAX_PARALLEL=2`, 4 workers x 4 threads could send 32 requests at once to the API's 4 workers. Possibly fewer workers with threads, or a per-process request semaphore. Needs `thread_sensitive=False` (phase 1 T2). | Responsiveness under concurrent users without overloading the API | R2; PLAN_api-v2 Assumptions |
| R6 | **Map insert** with the station location. Needs `lat/lon` in the `/metadata` stations (monitoring_db change; the station definitions have them). | README TODO | README |
| R7 | **Station photo.** Where photos are stored and served is to be decided (static assets in the image, or served by monitoring_db or nginx). | README TODO | README |
| R8 | **Suggestions for monitoring_db** (to raise there, not change here): a site/group field on Station, so that Mast 9's two stations (SIS2024-03, NUKI2026-M9) are grouped without relying on `name`; record the inclinometer mounting orientation (Tekbox Roll/Pitch vs Campbell X/Y); consistent `relative_z` for BatteryVoltage. | Robust mast grouping; comparable inclination across the logger change | PLAN_api-v2, "Notes on the sensor definitions" |
| ~~R9~~ | **Done 2026-12-05** (cleanup plan, branch `agent-cleanup`, not yet released). ~~**README cleanup.** "Installation" and "Direct Python Run" describe a local pip install of `requirements.txt` without hashes, which the project no longer uses (tests and runs are in Docker). The Notes section still speaks of the Django ORM.~~ | Outdated instructions | README |
| R10 | **Ground temperature profile below the ground temperature time series** (v2 page, for future consideration). Today the profile has its own card below the figure. Putting it right under the ground temperature row means rethinking the page structure: the time series is one figure with linked x axes for all sensor groups (zoom and pan apply to all), so the profile either splits that figure (and the linked axes have to be kept across figures, e.g. by syncing `relayout` events) or goes into it as a subplot with its own non-linked axes. | Profile and time series read together | You, review of phase 2 (2026-11-15) |
| R11 | **Day marker as a thin line** instead of the full-day band on the main figure (the band extends the x axis one day past the last daily point). | Cleaner end of the axis | STATUS_api-v2 open questions (kept as is, owner 2026-12-04) |
| ~~R12~~ | **Done 2026-12-05** (cleanup plan, branch `agent-cleanup`, not yet released). ~~**Remove the dormant two-station grouping.** Since the monitoring_db restructure (2026-12-02) every mast is one station (Mast 9 included), so grouping stations by `name` into one mast (`api_client.py` `_groups`, legend groups in `figures.py`, `profile.py`) is unused. Kept in 2026.5 and tested with a synthetic duplicate-name station.~~ | Less code | archive/PLAN_v2-switchover_COMPLETE.md, design notes |
| R13 | **v3 page at `/app/nuki/v3/` (under construction).** Same controls as today; below them, a tab per installation of the station (boreholes: ground temperature time series, profile, trumpet; masts and other kinds: line plots of every series), a "Recording devices" tab for health and unattached sensors, an optional comparison axis (1-2 station series, linked x), and a station-level download below the tabs. Plot types as reusable modules. | Installation-centred view; compare across installations | You (2026-12-05); PLAN_v3-layout |
| R14 | **Slow `installation=` on `/raw` (raise in monitoring_db).** Measured 2026-12-05 on the local dev backend (M6, Tekbox, one year): `/raw?installation=SIS2024-01&deveui=…` 8.9 s against 0.3 s for `/raw?deveui=…`; `/daily` with `installation=` is fast. Likely cause: `_apply_series_filters` filters measurements by `timeseries__sensor__installation`, a join in the main measurement query (not confirmed with EXPLAIN). Suggested fix there: resolve the installation's timeseries ids first and filter `timeseries_id__in`. Also slow: a `/raw` window that starts near a logger's first measurement (CR300 M6, start 2026-09-13/14: 4.1-4.3 s; start 2026-09-01 or a whole year: 0.13-0.26 s; same rows), probably the same plan problem. Until then v3 requests `/raw` per device over the window's unclipped chunks and keeps the installation's columns (more data per response, one request set per logger with All loggers); afterwards v3 can return to one `installation=` request. | v3 Full mode 10x slower than v2 | You (2026-12-05), PLAN_v3-layout |

## Finished plans

| Plan | Items | Done |
|---|---|---|
| Cleanup ([PLAN](archive/PLAN_cleanup_COMPLETE.md), [STATUS](archive/STATUS_cleanup_COMPLETE.md)) | R3 (InfluxDB/Django legacy, `INFLUXDB_*` settings; settings ignore unknown keys), R12 (one station per mast), R9 (README) | 2026-12-05, branch `agent-cleanup`; in the next release (no deploy-side change needed: a stale `INFLUXDB_*` in the production env file is ignored) |
| v2 switch-over and new identifiers ([PLAN](archive/PLAN_v2-switchover_COMPLETE.md), [STATUS](archive/STATUS_v2-switchover_COMPLETE.md), [your steps](archive/USER_STEPS_v2-switchover_COMPLETE.md)) | T15 of API v2; monitoring_db runbook step 7.1 (new station identifiers `NUKI-SIS-M*`) | 2026.5 deployed and checked 2026-12-04; archived 2026-12-05 (user step 5 not needed: the monitoring_db read-API aliases stay permanently) |
| API v2 ([PLAN](archive/PLAN_api-v2_COMPLETE.md), [STATUS](archive/STATUS_api-v2_COMPLETE.md), [your steps](archive/USER_STEPS_api-v2_COMPLETE.md)) | R1, R2, R5; T15 via PLAN_v2-switchover | 2026.2 and 2026.3 deployed 2026-11-15; switch-over in 2026.5, 2026-12-04 |
| V0.1 correction review page (plan in dtu_sus_monitoring_db `docs/archive/plan/PLAN_v0p1-correction_COMPLETE.md`, T3) | `/app/nuki/v2/v0p1-review/` (since 2026.5 at `/app/nuki/v0p1-review/`) (original vs corrected V0.1 data of Masts 6, 7, 9) and a note with a link under the V2 intro | 2026-12-03: `f1b609f` (branch `agent-v0p1-review`), release 2026.4.2, deployed and checked |
