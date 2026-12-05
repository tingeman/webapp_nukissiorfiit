# Plan: cleanup (roadmap R3, R12, R9)

## Goal

Remove code and docs left over from earlier designs, with no user-visible change: the InfluxDB/Django
legacy (R3), the dormant grouping of several stations into one mast (R12), and the outdated README
passages (R9). Owner request 2026-12-05 ("do the cleanup tasks"), so implementation goes ahead without a
separate approval; assumptions are reviewed afterwards.

## Design notes

- R3: `influxdb_url/token/org` in `app/config.py` are required today but read only by the legacy files.
  Removing them must not break startup where an env file still sets `INFLUXDB_*` (the production env file
  in dtu_sus_web_server does). `ConfigSettings` reads `.env` through `class Config: env_file`, where
  pydantic-settings forbids unknown keys by default, so the settings get `extra = "ignore"` explicitly.
  Then no change in dtu_sus_web_server is needed for the deploy; dropping the lines from the production
  env file is an optional later tidy-up there.
- R3: `influxdb-client` leaves `app/requirements.in`; the lock is regenerated with `scripts/compile_lock.py`
  (never edited by hand). `tests/run.sh` checks that `influxdb_client` imports in the image (line ~226)
  and writes dummy `INFLUXDB_*` values into the test env file; both go, and the smoke test named
  "unreachable InfluxDB" is renamed.
- R12: since the monitoring_db restructure (2026-12-02) every mast is one station. `_groups` in
  `app/v2/api_client.py` becomes one station per mast; the multi-station branches in `figures.py`
  (legend groups per station, `by_station`, per-station colours) and `profile.py` (`day_stations`,
  `station_list`, `day_station`) go. `join.py` keeps the station field (change records, download).
  `profile.js` already tolerates a missing `day_station`.

## Assumptions

- A1: the mast dict keeps the key `station_identifiers` as a one-element list (shape unchanged for
  callers and tests).
- A2: two stations whose names give the same mast label (does not happen today: names = identifiers):
  the one with the lower identifier is shown, the other is skipped with a logged warning.
- A3: the two `secrets/webapp_nuki_mdb-postgres*.env` files are untracked secrets; the agent does not
  delete them (owner may delete them by hand). Docs stop referring to them.
- A4: no release in this plan; the next release carries the cleanup.

## Tasks

### T1 - R3 legacy removal (implementer)
- Delete `app/django_integration/`, `app/influx_test.py`, `submit_to_influxdb.py`.
- `app/config.py`: drop the three `influxdb_*` fields; `extra = "ignore"` in the settings config.
- `webapp_nuki.env.example`: drop the INFLUXDB block. `app/requirements.in`: drop `influxdb-client`;
  regenerate the locks with `python scripts/compile_lock.py`.
- `tests/run.sh`: no `INFLUXDB_*` in the test env, no `influxdb_client` import check, smoke test renamed.
- Docs: README TODO line for R3, `CROSS_REPO_DEV_README.md` (TODO, mdb-postgres env file sections,
  Django ORM note), `CLAUDE.md` code-layout line about the legacy files.
- Acceptance: no reference to influx/django/mdb-postgres outside `docs/archive/`; image builds; full
  `tests/run.sh` passes.
- Tests: unit test that settings load with stale `INFLUXDB_*` variables present (env and `.env` file)
  and without them; the image check confirms `influxdb_client` is not installed.

### T2 - R12 remove the dormant two-station grouping (implementer)
- `app/v2/api_client.py` (`_groups`, `masts`, `mast`, `warm_up`), `figures.py`, `profile.py`,
  docstrings in `callbacks.py`, `join.py`; texts only used by the removed branches (`TRACE_STATION`,
  `PROFILE_LABEL_STATION` if unused afterwards).
- Tests: remove the deliberate multi-station tests (`test_mast9_two_stations`,
  `test_station_separation`, `test_figure_station_groups`, `test_profile_station_per_day`,
  `test_all_loggers_two_stations`, the `split_parts` helper; `test_profile_envelope_as_trumpet` rewritten
  on one station) and update `test_v2_profile.py`'s expected keys. Keep the single-station tests. Add:
  duplicate mast label -> lower identifier kept, warning logged (A2).
- Acceptance: page, profile, download and all-loggers view unchanged for the current fixtures; full
  `tests/run.sh` passes.

### T3 - R9 README (simple-task)
- Replace "Installation" and "Direct Python Run" by a short note that the app runs in Docker (point to
  "Build and test locally" and the local startup); remove the Django ORM / `db_connector` note; check
  "Build and test locally" against `tests/run.sh`.

### T4 - Review and finish (orchestrator)
- Fresh-context review of the branch, fixes, roadmap R3/R9/R12 marked done, archive this plan.

## Out of scope

- Releasing or deploying; editing dtu_sus_web_server (the production env file may keep `INFLUXDB_*`).
- R4 (threaded workers), R6/R7, R10, R11.
