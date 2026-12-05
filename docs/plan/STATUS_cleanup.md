# Status: cleanup (R3, R12, R9)

Plan: [PLAN_cleanup.md](PLAN_cleanup.md). Branch: `agent-cleanup` (from `develop/main` after `b59070c`).

## Now

T1 - R3 legacy removal (implementer), in progress.

## Done

(none)

## Open questions

- A1-A4 in the plan, for the owner to review.

## Notes for the next session

- Scope map 2026-12-05: legacy files exist only in `app/django_integration/`, `app/influx_test.py`,
  `submit_to_influxdb.py`; `tests/run.sh` ~116-120 (dummy INFLUXDB env), ~226 (influxdb_client import
  check), ~385 (smoke test name). Multi-station tests: test_v2_api_client.py:361, test_v2_join.py:145-312,
  test_v2_page.py:788, test_v2_profile.py:111.
