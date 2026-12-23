# Memory

Last audit: 2026-12-23 (clean)

<!-- NOT auto-loaded: only the first "Before You Start" row in CLAUDE.md brings this in.
     The user-level MEMORY.md (~/.claude/projects/...) is a separate, auto-loaded index.
     Navigational index only, read in full. PUBLIC repo: no key or personal-data detail here. -->

## Topic Files

| File | When to load | Key insight |
|------|-------------|-------------|
| `memory/gotcha-log.md` | Stuck or debugging | Promoted/Mechanized tables + one line per open lesson. Full text: `memory/archive/gotcha-log-archive.md` |
| `memory/hypothesis-log.md` | Before acting on a "probably transient / probably safe" belief | Open positions with the method that would settle them. Dormant (H6, H7, H8) and resolved (incl. H5: #9 git-as-archive **accepted, do not re-raise on size alone**): `memory/archive/hypothesis-log-resolved.md` |
| `memory/project_active_decisions.md` | Changing a severity, adding a workflow or schedule, adding a collector on a shared host, adding a registry entry, building or loosening a guard | Standing decisions, Jeroen's rulings, promoted patterns. **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them** |
| `memory/project_data_backfill_gaps.md` | Outage recovery, or pre-Oct-2025 files | Which collectors can backfill vs lose data permanently. Tool: `scripts/backfill_missed_run.py` |
| `memory/project_published_dataset_checklist.md` | Wiring a new collector into the publish set | The wiring `tests/unit/test_published_feed_registries.py` cannot see |
| `memory/fmea.md` | A data incident; choosing the next quality check | Living FMEA (H/M/L, owner Jeroen); a warning nobody acts on scores D = L. Ranked check list |
| `memory/archive/README.md` | A symptom or decision has history | Session retrospectives (index), resolved gotchas/hypotheses, the pre-2026-10-05 Current State |

## In flight

<!-- One line per active work item. Empty is a valid state — do not invent entries. -->

- **NEXT SESSION STARTS HERE (from 2026-12-23).** On "continue", in order:
  1. **Check slot 12-23** (first run with #34): elspot must have 48 points for 12-23 and 12-24 with no `partial_fetch_failed`, and no drift warning. Then close #34. Short or zero `balance_delta` in this slot is expected: a local test run spent TenneT's quota around 10:00 UTC. No span note is expected for `nordic_hydro` any more (next Tuesday slot: 12-29).
  2. **#107: repair the two `generation_mix` files with ENTSO-E zeros** (12-18, 12-19), dry-run first, tell Augur; then the all-types-zero check.
  3. **Prune on** (Jeroen's standing ask: prune, thin, mechanize, retire). Done 12-23: audit, test runner, incident rows archived. **Ask Jeroen first about retiring**: `docs/WEATHER_LOCATION_STRATEGY.md` (668 lines, a 2025 plan around the retired Google API), `docs/DASHBOARD_SETUP.md`, `collectors/googleweather.py` with the four `tests/manual/test_google_*` files (Jeroen 12-23: not in use; check for a leftover key on sadalsuud), `scripts/backfill_entsoe.py` (broken, #57). After that `fmea.md`, `.claude/review-profile.md`; a fresh reader compares old and new.
  4. **#103 follow-up**: watch augur#51 (the 11 uncertain onshore-only files, H16).
  5. **Next quality check** (`memory/fmea.md`): points per local day.
  6. **#108** (TenneT quota after a held slot): Jeroen's call; advice is leave it unless it recurs.
  7. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - A NED/GIE `partial_fetch_failed` streak is a real swallowed error, not noise.
  - **Outside reviews**: `outside-run review` works for Codex (until ~12-26) and Vibe (`local/vibe-home/`, claim `edh-vibe-standing`, max USD 2 per run). `local/` does not travel.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail; a watcher on situla mails at 06:15 if the slot is missing or short. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (`/update-drift` 2026-12-13: current). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks; warn-only checks include `flatline` and `day_ahead_price_agreement`), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history repaired 12-13 (#103), but delivery days 12-18/12-19 hold ENTSO-E zeros (#107); 11 onshore-only series left as published, uncertain (H16, augur#51). `grid_imbalance` balance_delta complete since slot 12-14, except 12-18 (zeros) and 12-20 (16 of 96): retries spent the quota. **The key allows 8 balance-delta calls a UTC day, refused calls included, shared with sadalsuud: never probe it casually.**
