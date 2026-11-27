---
name: plan-work
description: Start or resume a multi-step piece of work on webapp_nuki: write docs/plan/PLAN_<topic>.md and STATUS_<topic>.md in the format used here and in dtu_sus_web_server, link them from docs/roadmap.md, and resume from the status file in a fresh session. Use for any work with several tasks, several subagent runs, or work that spans sessions (e.g. the API v2 refactoring). Not for one-commit changes.
---

# Plan and status files

## Start

1. Read `docs/roadmap.md`. Find the item the work belongs to (R…).
2. Explore only what the work touches: the code here, and where relevant the API docs (`dtu_sus_monitoring_db/docs/read_api.md`), the reference app (`webapp_grl_tsp`) and the deployment (`dtu_sus_web_server`: compose file, nginx location, its `docs/plan/` for decisions about this app). Read those repositories only.
3. Collect open decisions that change the request pattern or load on the API, user-visible behaviour, or anything the deployment depends on (port, URL prefix, env variables, healthcheck). Ask them **in one batch**. Minor details get a default under **Assumptions**.
4. Pick `<topic>`: short, lowercase, `-` separated (e.g. `api-v2`). The branch will be `agent-<topic>`.
5. Write both files (templates below). Add or update a row in the roadmap's **Ongoing** table (create the section if missing), pointing to them.
6. Show me the plan and wait for approval, unless I said to go ahead.

## `docs/plan/PLAN_<topic>.md`

```markdown
# Plan: <title>

Status: **draft (<date>)**. Roadmap: <R… items>. Branch: `agent-<topic>` (from `<base branch>`).

## Goal
<numbered outcomes>

## Current state
<only what matters for this work, with file:line references>

## Design notes
<how; what is taken from the reference app; effect on the API (requests per update, range per request, parallelism)>

## Assumptions
<defaults picked without asking>

## Tasks
### T1. <title>
- Files: …
- Acceptance: …
- Validation: <unit tests / full tests/run.sh / bash -n …>
- Agent: implementer | simple-task | orchestrator | you
- Deployment impact: <none, or what dtu_sus_web_server must change>

## Out of scope
```

## `docs/plan/STATUS_<topic>.md`

```markdown
# Status: <title>

Plan: [PLAN_<topic>.md](PLAN_<topic>.md). Branch: `agent-<topic>`.

## Now
<one or two lines: what is next, who does it>

## Done
- T1 <date>: <one line> (`<commit>`)

## Open questions
## Notes for the next session
```

Steps only I can run (tagging a release, `build_image.sh`, deploying through dtu_sus_web_server, testing against the real API) go in the plan as tasks with Agent `you`, with the exact commands.

## Resume

In a fresh session: read the STATUS file, then the PLAN, then `git log --oneline -10` on the branch. Continue at **Now**. Don't re-plan finished tasks.

## Finish

When the last task is done (and released, if the plan includes a release):

1. Mark the roadmap items done (strike-through and **Done <date>**).
2. Read the PLAN ("Out of scope", "Assumptions", design notes that say "later") and the STATUS ("Open questions", "Notes for the next session") for anything deferred or suggested. Put each one into `docs/roadmap.md` as a new R item, or into the README TODO list if it is a small app feature. Code comments that say "remove after T<n>" count too. Items for dtu_sus_web_server are listed in the report for me.
3. Archive with `git mv`: `docs/plan/<NAME>_<topic>.md` → `docs/archive/<NAME>_<topic>_COMPLETE.md` for PLAN and STATUS. Update every reference (`grep -rn '_<topic>\.md'` over the repository, including the archived files' links to each other).
4. Remove the row from **Ongoing** and add one to **Finished plans** in the roadmap.
