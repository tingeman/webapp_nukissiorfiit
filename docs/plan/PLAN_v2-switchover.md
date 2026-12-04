# Plan: v2 page at /app/nuki/, classic page removed, new station identifiers

Written 2026-12-04. Covers T15 of `PLAN_api-v2.md` (switch-over) and step 7.1 of dtu_sus_monitoring_db
`docs/runbook_station_installation_rollout.md` (webapp_nuki uses the new identifiers).

## Goal

One page for the Nukissiorfiit masts: the v2 page moves from `/app/nuki/v2/` to `/app/nuki/`, the classic
page and its API v1 code (`app/db_connector.py`) are removed, and the app no longer knows the old station
identifiers (`SIS2024-0N`, `NUKI2026-Mx`). Since 2026-12-02 monitoring_db serves the masts as
`NUKI-SIS-M6` ... `NUKI-SIS-M13`, with Mast 9 as one station whose logger changed on 2026-09-19. Once
this release is deployed, monitoring_db can drop the identifier aliases from its read API (its roadmap,
"Read API").

## Design notes

- **One Dash app at `/app/nuki/`.** `app/app.py` stays the entry point (`gunicorn app:server`, Dockerfile
  unchanged) but keeps only the Flask server creation and the v2 mount. `v2.URL_PREFIX` becomes
  `/app/nuki/`. The healthcheck path `/app/nuki/` and nginx's `location /app/nuki/` stay as they are, so
  dtu_sus_web_server needs only the new pin.
- **Old URLs keep working.** `/app/nuki/v2` and `/app/nuki/v2/` answer `301` to `/app/nuki/` (bookmarks,
  the link in the V0.1 note in monitoring_db docs). The review page moves to `/app/nuki/v0p1-review/`;
  `/app/nuki/v2/v0p1-review/` (and its files) answer `301` to the new path. Flask rules for these
  must win over Dash's catch-all under `/app/nuki/`; a test proves it.
- **Identifiers.** `NUKI_STATION_PATTERN` default becomes `^NUKI-SIS-M[0-9]+$`. The production env file
  does not set the variable (owner, 2026-11-26, runbook step 0), so the default applies. Mast labels and
  sorting already come from the station `name`, not the identifier. Per-device selectors
  (`deveui:...`, `serial:<station>:<serial>`) use whatever identifier the metadata returns, so they follow
  the new names without a code change; the tests prove it with new-identifier fixtures.
- **Fixtures** (`tests/fixtures/metadata.json`, `make_fixtures.py`) are regenerated with the current
  production layout: `NUKI-SIS-M6` ... `NUKI-SIS-M13`, Mast 9 one station with two recording devices
  (Tekbox until 2026-09-19, CR300 after), plus one non-Nuki station that the pattern must filter out.
- **Mast 9 two-station grouping** (v2 groups stations by `name`) is left in place: identifier-agnostic,
  harmless with one station. Removing it is a later cleanup (roadmap).
- Removing `db_connector.py` breaks `app/mdb_test.py` and `app/validate_release_stage_c.py` (they import
  it); both are legacy scripts from before API v2 and are removed with it. The rest of the legacy code
  (InfluxDB, Django integration) stays for R3.

## Assumptions (defaults I chose; correct me)

- A1: permanent redirects (`301`), not `302`.
- A2: the review page stays available (at the new path) until you say it can go.
- A3: the three open questions of `STATUS_api-v2.md` keep their current defaults (Full = one year,
  profile drawn server-side, day marker as a band).
- A4: release `2026.5` after the merge; build, publish, pin and deploy as before (user steps written
  by the orchestrator after T2).
- A5: branch `agent-v2-switchover` from `develop/main` (`48d90a2`).

## Tasks

### T1 - v2 at `/app/nuki/`, classic page removed (implementer)
- `app/app.py`: keep server creation and the v2 mount only; remove the classic layout, helpers,
  callbacks and plotting. `app/v2/__init__.py`: `URL_PREFIX = "/app/nuki/"`, review page at
  `/app/nuki/v0p1-review/`, Flask redirects `/app/nuki/v2`, `/app/nuki/v2/`, `/app/nuki/v2/v0p1-review/`
  (+ its files) → new paths (`301`).
- Remove `app/db_connector.py`, `app/mdb_test.py`, `app/validate_release_stage_c.py`; the v1-only parts
  of `tests/fake_api.py` if nothing else uses them; `tests/unit/test_app.py`, `test_db_connector.py`,
  the classic half of `test_pages.py`; fix `tests/unit/support.py` (no db_connector import).
- Links and texts: drop the classic↔v2 links and the "classic page" sentences (`texts.py:14, 20`,
  `layout.py:163-175`); the V0.1 note links to the new review path.
- Hard-coded `/app/nuki/v2` in tests, `tests/smoke_check.py`, `tests/run.sh`, `README.md`, `CLAUDE.md`.
- **Tests to add/change:** `/app/nuki/` serves the v2 layout (200, v2 component ids present); Dash
  callbacks answer under `/app/nuki/_dash-update-component`; `/app/nuki/v2` and `/app/nuki/v2/` → `301`
  `/app/nuki/`; `/app/nuki/v2/v0p1-review/` and `.../data.json` → `301` to the new path; the new review
  path serves the three whitelisted files and `404` for others; the healthcheck path answers 200;
  smoke check covers the new paths.
- Acceptance: `bash tests/run.sh webapp_nuki:local` passes (unit, image, smoke); `grep -rn "app/nuki/v2"`
  finds only the redirect code, its tests and historical docs (plans, archive).

### T2 - new station identifiers (implementer)
- `config.py`, `api_client.py:324`, `webapp_nuki.env.example`: default pattern `^NUKI-SIS-M[0-9]+$`.
- Fixtures: regenerate as in the design notes; update test literals (`test_v2_page.py`, smoke check)
  and docstrings/examples that show old identifiers (`api_client.py:559, 580`, `callbacks.py:375`).
- **Tests to add/change:** the mast list from new-identifier metadata (all masts, sorted by number,
  non-Nuki station filtered out, an old identifier no longer matched); Mast 9 shows both loggers and the
  logger-change label at 2026-09-19; per-device selectors built from new identifiers resolve in the stub;
  the download and profile tests on the new fixtures.
- Acceptance: full `tests/run.sh` passes; `grep -rnE "SIS2024-0|NUKI2026" app tests` finds nothing
  except the V0.1 review data (borehole names, which are real) and comments that name the borehole.

### T3 - review, release steps (orchestrator)
- Fresh-context review of the branch; status update; ask for the ff-merge into `develop/main`.
- Write `USER_STEPS_v2-switchover.md`: tag `2026.5`, build, publish, pin in dtu_sus_web_server, deploy,
  checks (page, redirects, review page, healthcheck), then the access-log check that no client still
  sends an old identifier (runbook step 7.2), which unblocks the alias removal in monitoring_db.

## Out of scope

- Removing the identifier aliases in monitoring_db (its own release, after this one is deployed and the
  access log shows no old identifiers).
- Legacy cleanup R3 (InfluxDB, Django integration, `mdb-postgres` env files), threaded workers R4.
- Removing the dormant Mast 9 two-station grouping (roadmap).
- Changes to nginx or the healthcheck in dtu_sus_web_server (not needed: the path stays `/app/nuki/`).
