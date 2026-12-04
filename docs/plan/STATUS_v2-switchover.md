# Status: v2 switch-over and new identifiers

Plan: [PLAN_v2-switchover.md](PLAN_v2-switchover.md). Branch: `agent-v2-switchover` (from `develop/main` `48d90a2`).

## Now

Plan approved 2026-12-04 (owner: implement as much as possible, assumptions reviewed later). Current: T2 (implementer), not started. Next: T3.

## Done
- T1 2026-12-04: v2 page at /app/nuki/ (app.py = server + v2 mount only), classic page, db_connector.py and two legacy scripts removed with their tests (test_app, test_db_connector); 301 redirects from /app/nuki/v2[/], /app/nuki/v2/v0p1-review[/<name>] and other /app/nuki/v2/<path> (Dash-internal old paths 404); review page at /app/nuki/v0p1-review/; texts without 'classic'/'new page'; smoke check `redirects`; full run.sh 261 passed - (this commit)

## Open questions

- T1 (agent default): page title now "Nukissiorfiit masts", badge "In development", intro without "new layout" (it is the only page). Keep the badge, or drop it?
- T1 (agent default): old Dash-internal paths under /app/nuki/v2/ (`_dash-*`, assets) answer 404, not a redirect, so a tab left open on the old page shows a callback error once and needs a reload.

## Notes for the next session

- Code map (2026-12-04): classic page in `app/app.py` (layout 52-84, helpers 87-238, callbacks 245-323, plotting 326-379; server 45, v2 mount 382-384); v2 prefix `app/v2/__init__.py:31`, review route 34-57; healthcheck Dockerfile:81-82 and `tests/run.sh:255`; `db_connector.py` imported by `app.py`, `tests/unit/support.py:30`, `app/mdb_test.py`, `app/validate_release_stage_c.py`; tests importing `app` for `app.server`/`app.v2_app`: test_v2_page, test_v2_download, test_v2_profile, test_pages.
- Unit tests before the change: 315 (test_db_connector 60 and test_app 14 go with the classic page).
