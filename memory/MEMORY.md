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

- **NEXT SESSION STARTS HERE (from 2027-01-02).** On "continue", in order:
  1. Check slot 01-02, **the first with the new drift gate** (2027-01-02: a gap publishes and is mailed; `memory/project_active_decisions.md`): published, and `data/_known_shapes.json` committed with it. A block: `drift.out` on sadalsuud (`~/.local/state/edh-collector/`) names it. Also `border_capacity`: 20 of 20 series `ok` in `metadata.requests`.
     Open: German gaps (`generation_mix` solar since 12-27, wind since 12-29; load forecast and onshore wind forecast since 01-01): ENTSO-E or our query? Not looked into.
  2. **Build the outage feed** (#112) → `memory/work-items/entsoe-capacity-outages.md`.
  3. **Step and level-shift check** (Jeroen, 12-31): `memory/fmea.md` list item 1. Warn by mail, never block; measure false alarms on past data first.
  4. Small: stop publishing `data/market_proxy_cache.json` (Jeroen, 12-31). Only `collectors/market_proxies.py` reads it, as a 48 h fallback, and the clone is reset between runs: move it to the state folder like `EDH_CAPACITY_CACHE`, then `git rm` it.
  5. **Hypotheses**: H10, H13-H16 due 2027-01-11 (watch augur#51 for H16), H20 01-15, H18 01-27.
  6. **Prune on** (standing ask). Largest left: `CLAUDE.md`, `.claude/skills/release/SKILL.md`, `.claude/review-profile.md`. Kept on his word: `scripts/visualize_data.py`, `scripts/archive_to_monthly.py`.
  7. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - **Never push from a clone made before 2026-12-31** (history rewritten, #9).
  - A NED/GIE `partial_fetch_failed` streak is a real swallowed error, not noise.
  - **Outside reviews**: only through `outside-run review` (Vibe: `local/vibe-home/`, max USD 2 per run). `local/` does not travel.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail; a watcher on situla mails at 06:15 if the slot is missing or short. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (`/update-drift` 2027-01-01: current). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 22 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 22)"; [ "$n" -eq 22 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks; warn-only checks include `flatline` and `day_ahead_price_agreement`), schema drift (an addition or retype blocks, as does losing NL prices or load; other gaps warn), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history repaired 12-13 (#103), ENTSO-E zero rows repaired 12-25 (#107; one 10-25 row remains); 11 onshore-only series left as published, uncertain (H16, augur#51). `grid_imbalance` balance_delta complete since slot 12-14, except slots 12-18 and 12-23 (zeros) and 12-20 (16 of 96): retries spent the quota (12-23: a local test run). **The key allows 8 balance-delta calls a UTC day, refused calls included, shared with sadalsuud: never probe it casually.**
