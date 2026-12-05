# Cross-Repo Development Guide

This file is the operational guide for cross-repo local development and the place to document ongoing intended usage and workflow changes.

## TODOs
[] Ensure backend settings are in development and production .env files. Currently app is falling back to hard coded default settings (Release-C fix) See webapp_nuki.env.example for the variables and defaults.


## Scope

Repositories in shared workspace:
- Backend: `dtu_sus_monitoring_db`
- Frontend: `webapp_nukissiorfiit`

Goals:
- Keep existing production/remote-db settings intact.
- Use a local override path for development against local backend DB.

## Local Development Path (Current)

### Backend (local monitoring_db develop stack)
Start it from the backend repo (`dtu_sus_monitoring_db`) as described there (its README and `CLAUDE.md`).
This app only needs the API reachable at `BACKEND_API_BASE_URL` (see `webapp_nuki.env.example`).

### Frontend (base compose + local override)
From frontend repo root:

```powershell
docker compose --project-name nuki -f .\compose.develop.yml -f .\compose.develop.local.yml up -d --build webapp_nuki
```

### Optional: start frontend nginx too (serves port 80)

```powershell
docker compose --project-name nuki -f .\compose.develop.yml -f .\compose.develop.local.yml up -d --build nginx webapp_nuki
```

## Current Working State (2026-06-23)

Validated working setup:

- backend containers up: `webapp-monitoringdb-dev`, `mdb-nginx-service`, `mdb-timescaledb-dev`, `mdb-adminer-dev`
- frontend container up: `webapp-nuki`
- production dump restored into local TimescaleDB using backend restore script
- frontend app reachable and loading data against local backend DB

Reachable URLs:

- Frontend Dash app: <http://localhost:8050/app/nuki/>
- Backend admin direct: <http://localhost:8099/admin/>
- Backend admin via nginx: <http://localhost:8081/mdb/admin/>
- Adminer: <http://localhost:8080>

Important routing notes:

- backend root on `8099` does not provide a landing page; use `/admin/`
- backend nginx route is prefixed with `/mdb/`
- frontend Dash app is mounted at `/app/nuki/`

## Stop / Down Workflow

### Stop the frontend stack (keep containers)

Stop the backend stack from the backend repo.

```powershell
# frontend
docker compose --project-name nuki -f .\compose.develop.yml -f .\compose.develop.local.yml stop
```

### Remove the frontend stack

Remove the backend stack from the backend repo.

```powershell
# frontend
docker compose --project-name nuki -f .\compose.develop.yml -f .\compose.develop.local.yml down
```

## Why Override Instead of Editing Base

`compose.develop.yml` is kept as-is to preserve the existing working remote-db behavior.

`compose.develop.local.yml` only overrides the mounted env file for `webapp_nuki`:
- App env: `secrets/webapp_nuki.dev.env`

This avoids accidental changes to production-like defaults.

## Local-Only Env Files

Frontend local env file:
- `secrets/webapp_nuki.dev.env`

This is a local development file and should stay local-only.

## Git Workflow in Shared Workspace

Treat each repository independently:

1. Create/switch branch in each repo separately.
2. Commit in each repo separately.
3. Keep commit messages aligned when implementing cross-repo changes.

Suggested branch pattern:
- `develop/<topic>`

## Branch / Commit Checklist

Use this sequence before and after each cross-repo change.

1. Confirm active branch in both repos is the same topic branch (for example `develop/cross-repo-dev-path`).
2. Run status in each repo and review changed files before staging.
3. Stage and commit backend and frontend separately.
4. Keep commit messages aligned across repos for the same feature.
5. Push both branches before opening PRs.

Example commit style:
- Backend: `dev-path: prepare backend local stack compatibility`
- Frontend: `dev-path: add local compose override for db env`

## Ongoing Change Log (append entries)

- 2026-06-23: Added local override path using `compose.develop.local.yml` to preserve base compose behavior.
- 2026-06-23: Added frontend local env files with `.dev` naming for local DB and app settings.
- 2026-06-23: Added backend Bash dump script at `scripts/db/dump_postgres.sh` for full DB backups from env settings.
- 2026-06-23: Added restore workflow in `scripts/db/restore_postgres.sh` that recreates DB from `template0`, pins Timescale extension version from `compose.pins.env`, and restores production dump into local DB.
- 2026-06-23: Verified live local endpoints for backend and frontend stacks.
