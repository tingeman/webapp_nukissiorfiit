# Status: v2 switch-over and new identifiers (COMPLETE)

Plan: [PLAN_v2-switchover_COMPLETE.md](PLAN_v2-switchover_COMPLETE.md). Branch: `agent-v2-switchover` (from `develop/main` `48d90a2`).

## Now

Plan approved 2026-12-04 (owner: implement as much as possible, assumptions reviewed later). Owner 2026-12-04: Mast labels as they are (station names NUKI-SIS-M*; the 'Mast' texts stay), badge kept for now, assumptions A1-A5 accepted, ff-merge approved; the orchestrator tags, builds, publishes and pins 2026.5, the owner pushes, checks the hash and deploys (USER_STEPS step 3).
**Plan complete 2026-12-05, archived.** 2026.5 deployed 2026-12-04, checks passed, `main` = 2026.5. USER_STEPS step 5 (count old identifiers in data02's access log) is no longer needed: its only purpose was to unblock the alias removal in monitoring_db (runbook step 7.2), which the owner cancelled on 2026-12-05 (the read-API station aliases stay permanently). Open questions below were answered or are kept as defaults (badge kept; 'Mast' texts kept); follow-ups are in `docs/roadmap.md` (R3, R11, R12).

## Done
- T3 2026-12-04: fresh-context review (no bugs; Werkzeug ranks the static redirect rules above Dash's catch-all); fixes: exact relative Location asserted (unit + smoke), real callback payload with exact 200, describe() tests for the two-station and named-station cases, stale comments (style.css, download.py); USER_STEPS_v2-switchover.md written; full run.sh 266 passed - (this commit)
- T2 2026-12-04: default NUKI_STATION_PATTERN `^NUKI-SIS-M[0-9]+$` (config, api_client, env example); fixtures regenerated on the production layout (NUKI-SIS-M6/M7/M9/M12/M13, names = identifiers, Mast 9 one station with the logger change at 2026-09-19, GIOS-SIS and QAA2017-01 filtered out); dormant two-station grouping kept, tested with a synthetic duplicate-name station; heading leaves out the station when it equals the mast name; full run.sh 264 passed - (this commit)
- T1 2026-12-04: v2 page at /app/nuki/ (app.py = server + v2 mount only), classic page, db_connector.py and two legacy scripts removed with their tests (test_app, test_db_connector); 301 redirects from /app/nuki/v2[/], /app/nuki/v2/v0p1-review[/<name>] and other /app/nuki/v2/<path> (Dash-internal old paths 404); review page at /app/nuki/v0p1-review/; texts without 'classic'/'new page'; smoke check `redirects`; full run.sh 261 passed - (this commit)

## Open questions

- Release notes: a browser tab left open on the old /app/nuki/v2/ page shows one callback error and needs a reload (old Dash-internal paths answer 404).

- T2: production station names are the identifiers (`NUKI-SIS-M6` ...), so the mast dropdown, headings and download file names (`nuki_NUKI-SIS-M6_2026-2026.xlsx`) show them, as you decided on 2026-11-26 (monitoring_db runbook step 0). Texts that still say "Mast" on their own: the dropdown label `MAST = "Mast"` (texts.py:22), the xlsx Info row `XLSX_MAST = "Mast"` (now holding NUKI-SIS-M6), the V0.1 note "Masts 6, 7 and 9", and generic phrases ("Choose a mast", ...). Kept; say if you want e.g. "Station" instead, or friendly labels ("Mast 6") derived from the identifier.

- T1 (agent default): page title now "Nukissiorfiit masts", badge "In development", intro without "new layout" (it is the only page). Keep the badge, or drop it?
- T1 (agent default): old Dash-internal paths under /app/nuki/v2/ (`_dash-*`, assets) answer 404, not a redirect, so a tab left open on the old page shows a callback error once and needs a reload.

## Notes for the next session

- Code map (2026-12-04): classic page in `app/app.py` (layout 52-84, helpers 87-238, callbacks 245-323, plotting 326-379; server 45, v2 mount 382-384); v2 prefix `app/v2/__init__.py:31`, review route 34-57; healthcheck Dockerfile:81-82 and `tests/run.sh:255`; `db_connector.py` imported by `app.py`, `tests/unit/support.py:30`, `app/mdb_test.py`, `app/validate_release_stage_c.py`; tests importing `app` for `app.server`/`app.v2_app`: test_v2_page, test_v2_download, test_v2_profile, test_pages.
- Unit tests before the change: 315 (test_db_connector 60 and test_app 14 go with the classic page).
