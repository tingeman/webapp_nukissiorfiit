# Status: v3 page layout (installation tabs, modular plot cards)

Plan: [PLAN_v3-layout.md](PLAN_v3-layout.md). Branch: `agent-v3-layout`.

## Now
T1 (implementer): fixtures and fake API.

## Done

## Open questions

## Notes for the next session
- Decisions of 2026-12-05:
  - One page: the existing controls on top, installation tabs below them.
  - Health and unattached sensors go in one "Recording devices" tab.
  - Download is a station-level card below the tabs.
  - The comparison axis follows Daily/Full and the zoom refetch. It appears only while series are picked, through a "Compare with…" dropdown in the time series card (no toggle).
  - The page is served at `/app/nuki/v3/`, unlinked, with an under-construction banner.
