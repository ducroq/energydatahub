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

- **NEXT SESSION STARTS HERE (from 2026-12-31).** On "continue", in order:
  1. **Check the slots since 12-31**: published, no unexpected mail, augur's 05:00 run normal (`git log` in augur: "Daily update"). On sadalsuud: `cat ~/.local/state/edh-collector/last_status`. If the drift gate blocked: `scripts/explain_shape_hash.py`.
     - If slot 12-31 is missing on 01-01: augur's outage download starts 09:00 on our ENTSO-E key. Augur's session offered this stop, on situla: `systemctl --user stop augur-outages-de.timer augur-outages-de.service`; tell augur (#112).
  2. **#9: history rewritten 2026-12-31.** If slot 12-31 and augur's 01-01 run are normal: delete the three set-aside copies listed in `memory/work-items/compress-archive.md` (Jeroen: yes), close #9, archive that file. **Never push from a clone made before 12-31**; old commit ids: `memory/archive/commit-map-2026-12-31.txt`.
  3. **Build the border capacity feed** (#112, Jeroen 12-31: before the step check): A61, day-ahead and week-ahead, 5 borders both ways; findings in the issue. Never blocks a publish. Then the outage feed in steps (Jeroen, 12-31, replaces "wait for augur's test"): A80 for NL, BE, DE_LU, DK_1, NO_2, GB; FR, more zones, A78 and A79 after a check that they return data.
  4. **Build the step and level-shift check** (Jeroen, 12-31: after #112): `memory/fmea.md` list item 1. Warn by mail, never block; measure false alarms on past data first.
  5. **Prune on** (Jeroen's standing ask: prune, thin, mechanize, retire). Largest left: `.claude/skills/release/SKILL.md` (15.8k, read only on `/release`), `memory/project_active_decisions.md`. Kept on his word: `scripts/visualize_data.py`, `scripts/archive_to_monthly.py`.
  6. **2027-01-11**: H10, H13-H16 are due. H18: 01-27. Watch augur#51 (H16).
  7. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - A NED/GIE `partial_fetch_failed` streak is a real swallowed error, not noise.
  - **Outside reviews**: only through `outside-run review` (Vibe: `local/vibe-home/`, max USD 2 per run). Codex ended 12-26; no Copilot claim (Jeroen, 12-28: not now). `local/` does not travel.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail; a watcher on situla mails at 06:15 if the slot is missing or short. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (`/update-drift` 2026-12-13: current). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 21 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 21)"; [ "$n" -eq 21 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks; warn-only checks include `flatline` and `day_ahead_price_agreement`), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history repaired 12-13 (#103), ENTSO-E zero rows repaired 12-25 (#107; one 10-25 row remains); 11 onshore-only series left as published, uncertain (H16, augur#51). `grid_imbalance` balance_delta complete since slot 12-14, except slots 12-18 and 12-23 (zeros) and 12-20 (16 of 96): retries spent the quota (12-23: a local test run). **The key allows 8 balance-delta calls a UTC day, refused calls included, shared with sadalsuud: never probe it casually.**
