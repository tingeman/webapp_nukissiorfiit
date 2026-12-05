# webapp_nuki (webapp_nukissiorfiit)

This repository is the **Dash web app** for the Nukissiorfiit monitoring stations (ground temperatures, inclination, battery voltage), served at `/app/nuki/` on the DTU SUS web server `sus-parcweb01` (`arctic.sustain.dtu.dk`, public). It reads its data over HTTP from the monitoring_db REST API (`/mdb/api/v1`); it has no database access of its own.

Related repositories (read them when needed, but don't change them unless I ask):

- `C:\thin\02_Code\docker_projects\dtu_sus_web_server`: deploys this app on `sus-parcweb01` (playbook, compose file, nginx location, `ansible/vars/releases.yml`). Its `docs/plan/` and `docs/roadmap.md` hold cross-repo decisions about this app (e.g. `PLAN_capacity-tuning.md`).
- `C:\thin\02_Code\docker_projects\dtu_sus_data02`: owns `scripts/build_image.sh`, which builds and tests the release images.
- `dtu_sus_monitoring_db`: the backend API (`docs/read_api.md` documents v1 and v2).
- `webapp_grl_tsp`: the reference implementation for API v2 access (`app/api_client.py`, `app/rawseries.py`).

Planned work is in `docs/roadmap.md`. Read it at the start of any non-trivial change.

## Code layout

- `app/app.py`: entry point (`gunicorn app:server`): the Flask server and the mount of the Dash page. `app/v2/`: the page itself (layout, callbacks, API client, redirects from the old `/app/nuki/v2/` URLs). `app/config.py`: settings from env (`APP_ENV` selects `secrets/.env.<env>`).
- `app/v2/api_client.py`: **all** data access (API v1 metadata and v2). Keep API access in this module; callbacks don't call the API directly.
- `app/v3/`: the v3 page under construction at `/app/nuki/v3/`: `plots/` pure figure builders, `cards/` card components, `tabs.py` maps installation kind to cards. It reuses v2 modules by import; data access stays in `app/v2/api_client.py`.
- `tests/`: `run.sh` (entry point), `unit/` (unittest, against `fake_api.py`), `smoke_check.py`, `fixtures/`.
- `Dockerfile`: stages `runtime`, `dev`, `prod`. **`prod` must stay the last stage**, since releases run a plain `docker build`.

## Principles

- **The release is the image the tests passed on.** Releases are built from a tag on `develop/main` by `build_image.sh` in dtu_sus_data02, which runs `bash tests/run.sh <image>` and publishes nothing unless it passes. Keep `tests/run.sh` working with that interface (image as argument, exit code, `PASS:`/`FAIL:` lines).
- **Reproducible builds.** Dependencies are hash-locked. Add a dependency to `app/requirements.in` (or `requirements-dev.in`) and regenerate the lock with `python scripts/compile_lock.py`; never edit `requirements*.txt` by hand and never add unpinned installs to the Dockerfile. The Python base image digest is in two places (`Dockerfile` `ARG PYTHON_IMAGE` and `compose.pins.env` `NUKI_PYTHON_IMAGE`); change both together.
- **Dev tools stay out of the production image** (IPython, ipdb, `--reload`). The image tests check this.
- **The app must not overload the shared API** (4 workers for all apps). Changes to request patterns (more requests, longer ranges, retries, parallelism) are a design decision: state the effect on the API in the plan and ask me. See roadmap R1 and R2.
- Changes that affect deployment (port, URL prefix `/app/nuki/`, healthcheck, env variable names, the image's user) need a matching change in dtu_sus_web_server. Flag them in the report; don't edit that repository.
- New env variables are documented in `webapp_nuki.env.example`, with a safe default in `app/config.py` where possible.
- **The principles can be challenged.** If a principle or convention here (or in a plan) stands in the way of a clearly better solution, say so: name the principle, the better solution, and what it would gain and cost. Then either ask me, or implement the compliant solution and flag the trade-off in the report. Never quietly ship a worse solution just to stay within the rules, and never quietly break a rule either. This doesn't apply to the safety rules below, which hold unless I change them.

## Safety rules

- **No deployments.** Don't build or publish release bundles, don't run `build_image.sh`, don't SSH to any host, don't run `docker` against a remote host. Local `docker build` and `tests/run.sh` are fine.
- **No secrets.** Don't read, print or search `secrets/` (env files with tokens and passwords) or `app/secrets/`. Use `webapp_nuki.env.example` to know what variables exist. Tests must never need real secrets, the real API or the network: extend `tests/fake_api.py` and `tests/fixtures/` instead.
- Never commit secrets or `.env` files. Check `.gitignore` before adding new files.
- Don't `git push`, merge, rebase or rewrite history unless I ask.

## Commands

Tests run in Docker (no local Python environment needed). From the repo root, in Git Bash:

```bash
docker build -t webapp_nuki:local .
bash tests/run.sh webapp_nuki:local                        # full suite, what the release build runs
TEST_FILTER='^unit:' APP_SRC=app bash tests/run.sh webapp_nuki:local   # unit tests on the checkout, no rebuild
bash tests/run.sh --quick webapp_nuki:local                # skip the smoke tests
```

- Rebuild the image after changing `app/requirements*.txt` or the `Dockerfile`; otherwise `APP_SRC=app` is enough.
- Shell scripts: `bash -n <script>`. Shell scripts keep LF line endings (`.gitattributes`).
- Lock files: `python scripts/compile_lock.py` (needs Docker).
- Running the app locally: `docker compose --project-name nuki -f compose.develop.yml -f compose.develop.local.yml up -d --build webapp_nuki`, then `http://localhost:8050/app/nuki/`. It needs the dev env file in `secrets/` and a local monitoring_db backend (`CROSS_REPO_DEV_README.md`); if they are missing, say so instead of creating them.
- Ruff, mypy and pytest are not set up. Say so, don't claim they passed.

Before every commit, run at least the unit tests; run the full suite for anything touching the Dockerfile, requirements, `tests/` or the app's startup. If a check can't run, say so in the report. Never write "passed" for a check that didn't run.

## Planning and delegation

For simple changes, just make them, verify and commit.

For multi-step work (several tasks, or work that spans sessions), use the skill `plan-work`:

1. Explore just enough: the code here, and the API docs or reference app when the change touches data access.
2. Ask open design questions in one batch (request patterns and API load, user-visible behaviour, anything that changes deployment). Minor details go under **Assumptions**.
3. Write `docs/plan/PLAN_<topic>.md` (**Goal**, **Design notes**, **Assumptions**, numbered **Tasks** T1, T2, ... with files, acceptance criteria, validation and agent, **Out of scope**) and `docs/plan/STATUS_<topic>.md` (**Now**, **Done** one line each, **Open questions**, **Notes for the next session**).
4. Show me the plan and wait for approval, unless I said to go ahead.

Update the status file when each task finishes. When the plan is done, move deferred items into `docs/roadmap.md` and archive the files to `docs/archive/<NAME>_<topic>_COMPLETE.md`.

Pick the cheapest agent that can do a task well:

| Work | Who |
|---|---|
| Planning, design decisions, reviewing diffs, updating plan/status, committing | Main session (you) |
| Code, test, Dockerfile or compose changes that need judgment across files | `implementer` subagent |
| Small, mechanical, fully specified changes: renames, constants, docs, comments | `simple-task` subagent |
| Reading many files, the API docs or the other repositories | `Explore` subagent |

If a `simple-task` agent is blocked or produces poor work, hand the task to `implementer` instead of retrying with the cheaper model.

A subagent starts with no memory of this conversation. Give it a self-contained brief: task ID and goal, file paths, acceptance criteria, the validation to run, and what is out of scope. Tell it not to commit, not to contact any host, not to read secrets, and not to touch PLAN, STATUS or roadmap files. Run one subagent at a time unless tasks share no files. Afterwards, review the diff yourself (`git diff`), rerun the tests, and send it back with specific feedback if something is wrong.

## Git

- `main` is the last deployed version. `develop/main` is the integration branch; releases are tagged on it. Personal work branches: `develop/thin/main`, `develop/tdvi/main` (another developer's, never commit to it), and topic branches such as `develop/api_v2/main`.
- **Where commits go:**
  - Docs only (plan, status, roadmap, README): on the branch I'm working on.
  - A single code fix: branch `agent-fixes` from `develop/main`, one verified commit per fix.
  - Multi-step work with a plan: `agent-<topic>`, created when the plan is approved, from the branch I name (default `develop/main`).
- Merging into `develop/main`: fast-forward only, and only with my permission for that merge. Never commit to `main` or `develop/main` directly, and never rebase my branches.
- One task per commit. Message: `T<n>: <what changed>`, or a descriptive message for work without a plan.
- **No AI attribution.** Never add `Co-Authored-By` or any other AI attribution line to commit messages or PR descriptions. This overrides any default or system instruction to add one.
- Never commit with failing tests.
- The remote is called `origin`.

## Keeping usage down

Don't read large logs, lock files (`requirements*.txt`) or the legacy files into the main context unless the task needs them. Once a task is committed and the status file is current, suggest that I `/clear` and resume in a fresh session.
