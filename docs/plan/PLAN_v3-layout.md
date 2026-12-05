# Plan: v3 page layout (installation tabs, modular plot cards)

Status: **approved (2026-12-05)**. Roadmap: R13 (new); touches R10 (profile next to the time series). Branch: `agent-v3-layout` (from `develop/main`).

## Goal

1. A second, "under construction" page at `/app/nuki/v3/`, developed in parallel with the current page at `/app/nuki/` (which stays unchanged). It isn't linked from the current page.
2. One page per station. At the top are the existing controls (mast, logger, time range, Daily/Full). Below them is a **tabbed section with one tab per installation** of the station. These are the borehole(s) and the mast, plus a last **"Recording devices"** tab for health sensors and sensors without an installation.
3. Each installation kind gets its own set of cards:
   - **borehole**: ground temperature time series (Daily/Full, as today), ground temperature profile (daily/raw, day slider, as today), annual trumpet plot (ported from webapp_grl_tsp).
   - **mast** (transmission line mast), and any other or future kind (e.g. a weather station mast): basic line plots of every time series of the installation.
   - **Recording devices**: a device picker, then basic line plots of that device's health series and of its sensors that have no installation.
4. A **comparison axis** on the time series card of every tab. It **exists only while the user has picked series to compare**: with no picks there is no extra row, and no request. Picking one or two other time series of the station (e.g. air temperature or inclination next to borehole temperatures) adds a row below the tab's time series, in the same figure (linked x: zoom and pan apply to both). Clearing the picks removes the row.
5. A **station-level download card below the tabs**, with the current recording-device selection (reuses `app/v2/download.py`).
6. **Plot types as reusable modules**: pure figure builders, plus card components that can be placed in any tab (or later on another page).

## Current state

- `app/app.py:24-25` mounts one Dash app (`v2.create_app(server)`) at `/app/nuki/` (`app/v2/__init__.py:86-107`, `routes_pathname_prefix=URL_PREFIX`).
- The page is logger-centric. The controls are mast → logger (one logger or "All loggers") → period → Daily/Full (`app/v2/layout.py:60`). One figure holds all sensor groups as rows with linked x (`app/v2/figures.py:273` `data_figure`). Then come the profile card (`layout.py:95`, `profile.py`, `figures.py:468` `profile_spec`) and the download card (`layout.py:126`, `download.py:339` `export`).
- Data access is in `app/v2/api_client.py`: per-logger requests (`logger_params`, `:153`), daily/raw chunks (`:207`, `:230`), a metadata cache per station (`:43-83`), and series selectors by role (`ground_temperature`, `inclination`, `battery`, `weather`, `:756-818`). `join.py` stitches series across logger changes ("All loggers") and already reads the sensor's `installation` from the column details (`join.py:42-50`).
- `app/v2/trumpet.py` is a port of webapp_grl_tsp's computation (envelopes). The annual **trumpet figure** itself (`webapp_grl_tsp/app/figures.py:196` `trumpet_figure`) hasn't been ported.
- The API (`dtu_sus_monitoring_db/docs/read_api.md`):
  - Each station in `/metadata` lists `installations` with `identifier, kind, name, commissioned_at, decommissioned_at`. The kinds in use are `borehole` and `mast` (`ingestion/definition_conversion/tree.py`).
  - Each sensor has `installation` (identifier or null) and `role` (`measurement` | `health`).
  - Measurement endpoints accept `installation=` (optionally with `serial`/`deveui` to narrow to one device), plus the filters `sensor_name__in` and `timeseries_name`. In installation mode, column keys get the device serial as a prefix.
- The test metadata fixture (`tests/fixtures/metadata.json`) is older than this: stations have no `installations`, and `role` holds values like `ground_temperature`. The fake API knows neither the `installation` selector nor the filters.

## Design notes

**Page and mounting.** `app/v3/` is a new package with its own Dash app, `v3.create_app(server)`, called from `app.py` after v2. It uses `routes_pathname_prefix="/app/nuki/v3/"` and has its own callbacks and assets, so there are no ID clashes with v2. The nginx location `/app/nuki/` already covers the path. One thing to verify in T3: the v2 app's catch-all route (`/app/nuki/<path:path>`) must not shadow `/app/nuki/v3/`. Werkzeug ranks static segments above converters, but a test pins it. An "under construction" banner sits at the top.

**Controls (station level, shared by all tabs).** They are the same as v2: mast, logger (default "All loggers"), period, Daily/Full. The logger choice filters every tab:
- With "All loggers", a tab shows the installation across logger changes (joined with `join.py`), and change markers show where the logger changed.
- With one logger, every request adds that device's `serial`/`deveui`. Tabs of installations that logger never recorded are disabled, with a note.

**Tabs.** They are built from the station's metadata (already loaded and cached, so no extra request):
- Order: boreholes, then masts, then other kinds, then "Recording devices".
- Label: the installation name or identifier, plus the kind. Decommissioned installations show their dates in the tab's header.
- **Lazy**: only the active tab fetches data. The result is kept in a `dcc.Store` per tab, keyed by (installation, logger, period, mode), so switching back to a tab doesn't refetch.

**Module structure (the reusable part).**
- `app/v3/plots/`: pure figure builders. Each takes plain data and options and returns a `go.Figure` or a figure dict, with no Dash callbacks and no HTTP.
  - `timeseries.py`: rows with linked x, plus an optional comparison row. It wraps `v2.figures.data_figure` and `rows`.
  - `lines.py`: a generic panel per unit or time series, for masts and devices.
  - `profile.py`: wraps `v2.figures.profile_spec` and `v2.profile`.
  - `trumpet.py`: the port of `webapp_grl_tsp/app/figures.py:196` `trumpet_figure`, on top of the existing `v2/trumpet.py` computation.
- `app/v3/cards/`: one module per card type: `gt_timeseries`, `gt_profile`, `trumpet`, `generic_lines`, `devices`, `download`. Each exposes `layout(scope)` and `register(app, ctx)`. Component IDs are dicts (`{"card": "gt-profile", "scope": "<installation>"}`), so `MATCH` callbacks serve every instance. `scope` is an installation identifier or a device.
- `app/v3/tabs.py` maps an installation kind to its list of cards (`borehole` → gt_timeseries, gt_profile, trumpet; anything else → generic_lines).
- v3 **imports** the v2 modules (`figures`, `profile`, `trumpet`, `join`, `rawseries`, `download`) and doesn't copy them. When v3 replaces v2, the shared modules move into a common package (out of scope).
- All data access stays in `api_client.py`. New functions there:
  - an installation-scoped daily/raw fetch (`installation=`, optionally narrowed to one logger),
  - a filtered series fetch (`station` + `sensor_name__in` + `timeseries_name`) for the comparison axis and the devices tab,
  - a station model from metadata: installations with kind and period, sensors per installation, and health and unattached sensors per device.

  To keep the v2 page's tests untouched, the new functions sit next to the existing ones (no shared refactor).

**Comparison axis.** Selection: a searchable multi-select dropdown, **"Compare with…"**, in the header of the time series card (borehole and generic cards alike), placeholder "Add a series from this station". There's no separate toggle: the picks are the switch. Options come from the station's metadata (no request), are limited to the selected logger (or all loggers), and leave out the series already shown in this card. Each option label starts with its group, so typing filters naturally: `Mast · Air temperature (°C)`, `Mast · Inclination X (°)`, `Borehole SIS2024-03 · 2.0 m`, `CR300_M9 · Battery (V)`. Dash dropdowns have no option groups, so the label carries the group, ordered installations → devices. With 2 picks, the remaining options are disabled; removing a chip (×) frees a slot, and removing both removes the row. The picks belong to the tab (kept in the tab's store), so each tab has its own comparison, and a change of mast clears them. When a pick is made, the figure is rebuilt with one extra row in the same `make_subplots` figure (`shared_xaxes`), so zoom and pan stay linked without syncing `relayout` events across figures. If the two picks have different units, the second one goes on a right-hand y axis of that row. The picks follow the Daily/Full switch, and in Full mode they follow the zoom refetch too (decided 2026-12-05).

**Download.** A station-level card below the tabs. It is the same as v2's download card: device checkboxes and a year range, using `download.export` as it is.

**Effect on the API** (decided 2026-12-05, see Assumptions for the limits):
- Opening a tab: the same daily (or raw) chunked requests as today's view, but for one installation (`installation=`). That means fewer columns than today's "All loggers" mast view, which fetches whole loggers. Other tabs fetch nothing until they're opened, and opened tabs aren't refetched while the controls stay the same.
- Comparison axis: no requests while nothing is picked. With picks, one filtered request per picked series per chunk (at most 2 series), through the existing `BACKEND_API_MAX_PARALLEL` cap (2). Each zoom refetch in Full mode adds the same.
- Recording devices tab: one filtered request per chunk (`serial`/`deveui` + `sensor_name__in` of that device's health and unattached sensors). This doesn't fetch the whole device.
- Metadata: unchanged (one cached `/api/v2/metadata?station=` per station). Download: unchanged.
- Net effect: no more requests than v2 for the same view, unless series are picked for comparison (+1–2 narrow requests per update). Retries, chunk sizes and parallelism are unchanged.

## Assumptions

- The period and the Daily/Full switch are shared by all tabs (station level), not set per tab.
- Kinds other than `borehole` get the generic card set. There's no `weather` kind in monitoring_db yet; a weather station mast would be a `mast` today and gets the same generic cards.
- A sensor with an `installation` whose role is `health` (if any) appears in its installation's tab, not in Recording devices. Recording devices shows `role == health` **or** `installation == null`.
- Sensors with no `role`/`installation` (older API) appear in Recording devices, so nothing disappears.
- Trumpet card: a year picker (default: the last complete year in the period), using daily data already fetched for the tab (no extra request). If the period doesn't cover a full year, the card says so.
- No deep links (`?station=&tab=`) in this plan.
- The v2 page, its URLs and its tests stay untouched, apart from the shared imports.
- Tests use the fake API only. The fixture gets realistic `installations` and `role` values (`measurement`/`health`). The current `role` values (`ground_temperature`, ...) are replaced only where the v2 tests don't depend on them; if they do, both shapes are kept.

## Tasks

### Phase A: data and skeleton

### T1. Fixtures and fake API: installations, roles, filters
- Files: `tests/fixtures/metadata.json`, `tests/fixtures/measurements_v2.json` (`make_fixtures.py` if the fixtures are generated), `tests/fake_api.py`, `tests/unit/test_fake_api.py`.
- Acceptance:
  - Station entries have `installations` (boreholes and a mast; Mast 9 has two boreholes and a mast; one decommissioned borehole), and sensors have `installation` and `role` as the API documents them.
  - The fake API answers `installation=` (alone, or with `serial`/`deveui`/`station`; `SELECTOR_MISMATCH`; unknown → 404), `sensor_name__in` and `timeseries_name`. Column keys in installation mode get the serial prefix.
  - The existing v2 tests still pass.
- Validation: `TEST_FILTER='^unit:' APP_SRC=app bash tests/run.sh webapp_nuki:local`.
- Agent: implementer.
- Deployment impact: none.

### T2. api_client: station model and installation-scoped fetches
- Files: `app/v2/api_client.py` (new functions only), `tests/unit/test_v3_api_client.py`.
- Acceptance:
  - `station_model(meta)`: installations (identifier, kind, name, period, sensors, devices that recorded them), plus health and unattached sensors per device.
  - An installation daily/raw fetch: chunked, through the parallel cap, optionally narrowed to one logger, and its result joins with `join.py`.
  - A filtered series fetch (`sensor_name__in`, `timeseries_name`).
  - Error mapping as in the existing fetches. Existing functions are unchanged.
- Validation: unit tests.
- Agent: implementer.
- Deployment impact: none.

### T3. v3 page skeleton at /app/nuki/v3/
- Files: `app/v3/__init__.py`, `app/v3/layout.py`, `app/v3/callbacks.py`, `app/v3/tabs.py`, `app/v3/texts.py`, `app/app.py`, `tests/unit/test_v3_page.py`, `tests/smoke_check.py`.
- Acceptance:
  - `/app/nuki/v3/` serves the page: the banner; the mast/logger/period/Daily-Full controls (reusing v2 helpers where possible); a tab per installation plus Recording devices, in the documented order; placeholder cards; lazy activation; tabs disabled for a single logger that never recorded them; the download placeholder below the tabs.
  - `/app/nuki/`, `/app/nuki/v0p1-review/` and the `/app/nuki/v2/` redirects behave as before, and a test pins that the v2 catch-all doesn't shadow v3.
- Validation: full `bash tests/run.sh webapp_nuki:local` (touches the app's startup), after `docker build`.
- Agent: implementer.
- Deployment impact: none (same port, prefix, healthcheck, env). To confirm in the report: the nginx `location /app/nuki/` covers the subpath.

### Phase B: plot modules and tab contents

### T4. Plot builders and card interface
- Files: `app/v3/plots/{__init__,timeseries,lines,profile,trumpet}.py`, `app/v3/cards/__init__.py`, `tests/unit/test_v3_plots.py`.
- Acceptance:
  - Pure builders as in the design notes. `trumpet.py` ports `webapp_grl_tsp/app/figures.py:196` with a "keep in step" note.
  - The card interface (`layout(scope)`, `register(app, ctx)`, dict IDs, `MATCH`) is documented in `cards/__init__.py`.
  - Builders are tested on fixture data, without Dash.
- Validation: unit tests.
- Agent: implementer.
- Deployment impact: none.

### T5. Borehole tab: time series, profile, trumpet cards
- Files: `app/v3/cards/{gt_timeseries,gt_profile,trumpet}.py`, `app/v3/tabs.py`, `app/v3/callbacks.py`, tests.
- Acceptance:
  - The time series card behaves as v2's ground temperature row: Daily/Full, raw refetch on zoom, logger-change markers.
  - The profile card has a day slider and envelope options as in v2.
  - The trumpet card has a year picker and uses the tab's daily data without an extra request.
  - Mast 9's two boreholes are two tabs with their own data.
- Validation: unit tests; a manual check against the fake API is optional.
- Agent: implementer.
- Deployment impact: none.

### T6. Mast/generic tab: line plots of every time series
- Files: `app/v3/cards/generic_lines.py`, `app/v3/tabs.py`, tests.
- Acceptance:
  - One panel per time series (or per unit group, e.g. inclination X/Y together), with linked x. Daily/Full and zoom refetch work as on the borehole card.
  - Any kind other than borehole uses this card.
- Validation: unit tests.
- Agent: implementer.
- Deployment impact: none.

### T7. Recording devices tab
- Files: `app/v3/cards/devices.py`, `app/v3/tabs.py`, tests.
- Acceptance:
  - A device picker (defaults to the logger selection, or the most recent device with "All loggers").
  - Generic line plots of that device's health and unattached series, fetched with the filtered request (not the whole device).
- Validation: unit tests.
- Agent: implementer.
- Deployment impact: none.

### Phase C: comparison and download

### T8. Comparison axis
- Files: `app/v3/cards/gt_timeseries.py`, `app/v3/cards/generic_lines.py` (or a shared `compare.py`), `app/v3/plots/timeseries.py`, tests.
- Acceptance:
  - With no picks, the card shows no comparison row and makes no request. Picking adds the row; clearing all picks removes it.
  - The "Compare with…" dropdown holds at most 2 station time series. The labels are prefixed by installation or device, the card's own series are left out, and the options follow the logger selection. Picks are per tab and cleared on a mast change. The extra row is in the same figure, with linked zoom, and a right-hand y axis for a second unit.
  - The picks follow Daily/Full and the zoom refetch. A test counts the fake API requests: +1 per picked series per chunk, none while nothing is picked.
- Validation: unit tests.
- Agent: implementer.
- Deployment impact: none.

### T9. Station-level download card below the tabs
- Files: `app/v3/cards/download.py`, `app/v3/layout.py`, tests.
- Acceptance: the same behaviour as v2's download (device checkboxes, year range, time budget), reusing `download.export`, placed below the tab section.
- Validation: unit tests.
- Agent: implementer.
- Deployment impact: none.

### Phase D: review and trial

### T10. Review, docs, full suite
- Files: README (a short v3 section), `app/v3/__init__.py` docstring, STATUS.
- Acceptance: the whole branch diff is reviewed, and the full `tests/run.sh` passes on a fresh image.
- Validation: `docker build -t webapp_nuki:local . && bash tests/run.sh webapp_nuki:local`.
- Agent: you (main session), simple-task for docs.
- Deployment impact: none.

### T11. Trial against a real backend (you)
- Local: `docker compose --project-name nuki -f compose.develop.yml -f compose.develop.local.yml up -d --build webapp_nuki`, then open `http://localhost:8050/app/nuki/v3/` (needs the dev env file and a local monitoring_db, `CROSS_REPO_DEV_README.md`).
- Then, if you choose: merge `agent-v3-layout` into `develop/main`, tag, `build_image.sh` and deploy through dtu_sus_web_server as usual. The page goes live at `/app/nuki/v3/`, unlinked.
- Agent: you.

Subagents run one at a time: T5–T7 all touch `tabs.py` and `callbacks.py`.

## Out of scope

- Replacing the v2 page with v3, a link from the v2 page, and moving the shared modules into a common package (a later decision after T11).
- Deep links to a station or tab.
- A per-tab period.
- Map and photo (R6, R7).
- Threaded workers (R4).
- monitoring_db changes, e.g. a `weather` installation kind or a filter by `role` (would go to R8).
