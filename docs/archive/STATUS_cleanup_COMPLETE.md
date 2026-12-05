# Status: cleanup (R3, R12, R9) (COMPLETE)

Plan: [PLAN_cleanup_COMPLETE.md](PLAN_cleanup_COMPLETE.md). Branch: `agent-cleanup` (from `develop/main` after `b59070c`).

## Now

**Plan complete 2026-12-05, archived.** Branch `agent-cleanup` waits for the owner's OK to fast-forward `develop/main`; the next release carries it.

## Done

- T4 2026-12-05: fresh-context review of develop/main..agent-cleanup: no correctness bugs; not changed (minor): the duplicate-label warning repeats per `_stations` call (cannot happen with current data), stale `station_list`/`day_station` absence assertions in test_v2_all_loggers.py/test_v2_join.py (pass trivially); roadmap R3/R9/R12 done, plan archived - (this commit)
- T3 2026-12-05: README Installation = Docker only (hash-locked), Direct Python Run removed, 2025-08-29 note rewritten as history; devcontainer name without "Django"; done inline (docs only); unit tests 251 passed - 26cc3f6
- T2 2026-12-05: one station per mast (`_stations`, A1 one-element `station_identifiers`, A2 duplicate label -> lower identifier + warning); figures/profile/profile.js multi-station branches and TRACE_STATION/PROFILE_LABEL_STATION removed; 5 multi-station tests removed (deliberate), envelope test rewritten on one station, test_duplicate_mast_label added; store key `stations` kept for joined series (asserted by all-loggers tests, unused by profile.js); full run.sh 266 passed - d94a098
- T1 2026-12-05: legacy removed (django_integration, influx_test.py, submit_to_influxdb.py, influxdb_* settings, influxdb-client + reactivex from the lock); settings ignore unknown keys (`extra = "ignore"`); test_config.py (3 tests) and image test "lacks influxdb_client"; CROSS_REPO_DEV_README Django/mdb-postgres sections removed; full run.sh 270 passed - aabf24c

## Open questions

- A1, A2, A4 in the plan, for the owner to review. A3 settled: the owner deleted the two `secrets/webapp_nuki_mdb-postgres*.env` files by hand (2026-12-05).
- Left for T3 or later (not R3 scope): `.devcontainer/devcontainer.json` name "... Django Dev Container"; `.gitignore` "Django stuff" block; README Notes entry 2025-08-29 (Django ORM, db_connector) is T3.

## Notes for the next session

- Scope map 2026-12-05: legacy files exist only in `app/django_integration/`, `app/influx_test.py`,
  `submit_to_influxdb.py`; `tests/run.sh` ~116-120 (dummy INFLUXDB env), ~226 (influxdb_client import
  check), ~385 (smoke test name). Multi-station tests: test_v2_api_client.py:361, test_v2_join.py:145-312,
  test_v2_page.py:788, test_v2_profile.py:111.
