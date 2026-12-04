# Status: v2 switch-over and new identifiers

Plan: [PLAN_v2-switchover.md](PLAN_v2-switchover.md). Branch: `agent-v2-switchover` (from `develop/main` `48d90a2`).

## Now

Plan approved 2026-12-04 (owner: implement as much as possible, assumptions reviewed later). Current: T1 (implementer), not started. Next: T2, T3.

## Done

## Open questions

## Notes for the next session

- Code map (2026-12-04): classic page in `app/app.py` (layout 52-84, helpers 87-238, callbacks 245-323, plotting 326-379; server 45, v2 mount 382-384); v2 prefix `app/v2/__init__.py:31`, review route 34-57; healthcheck Dockerfile:81-82 and `tests/run.sh:255`; `db_connector.py` imported by `app.py`, `tests/unit/support.py:30`, `app/mdb_test.py`, `app/validate_release_stage_c.py`; tests importing `app` for `app.server`/`app.v2_app`: test_v2_page, test_v2_download, test_v2_profile, test_pages.
- Unit tests before the change: 315 (test_db_connector 60 and test_app 14 go with the classic page).
