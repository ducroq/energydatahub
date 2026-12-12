# Memory

<!-- NOT auto-loaded: only the first "Before You Start" row in CLAUDE.md brings this in.
     The user-level MEMORY.md (~/.claude/projects/...) is a separate, auto-loaded index.
     Navigational index only, read in full. PUBLIC repo: no key or personal-data detail here. -->

## Topic Files

| File | When to load | Key insight |
|------|-------------|-------------|
| `memory/gotcha-log.md` | Stuck or debugging | Open problem-fix entries + Promoted/Mechanized tables. Resolved ones: `memory/archive/gotcha-log-archive.md` |
| `memory/hypothesis-log.md` | Before acting on a "probably transient / probably safe" belief | Open positions with the method that would settle them. Dormant (H6, H7, H8) and resolved (incl. H5: #9 git-as-archive **accepted, do not re-raise on size alone**): `memory/archive/hypothesis-log-resolved.md` |
| `memory/project_active_decisions.md` | Changing a severity, adding a workflow or schedule, adding a collector on a shared host, adding a registry entry, building or loosening a guard | Standing decisions + promoted patterns. **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them** |
| `memory/project_data_backfill_gaps.md` | Outage recovery, or pre-Oct-2025 files | Which collectors can backfill vs lose data permanently. Tool: `scripts/backfill_missed_run.py` |
| `memory/project_published_dataset_checklist.md` | Wiring a new collector into the publish set | The wiring `tests/unit/test_published_feed_registries.py` cannot see |
| `memory/fmea.md` | A data incident; choosing the next quality check | Living FMEA (H/M/L, owner Jeroen); a warning nobody acts on scores D = L. Ranked check list |
| `memory/archive/README.md` | A symptom or decision has history | Session retrospectives (index), resolved gotchas/hypotheses, the pre-2026-10-05 Current State |

## In flight

<!-- One line per active work item. Empty is a valid state — do not invent entries. -->

- **NEXT SESSION STARTS HERE (2026-12-12).** On "continue", in order:
  1. **Check the 12-12 and 12-13 runs.** 12-12: sadalsuud should have rebuilt its venv (google libs dropped): check it published; TenneT likely missing (quota spent by probing). 12-13: `grid_imbalance` metadata `balance_delta_status` = complete and no `balance_delta_*` issue proves the 4h-window fix; the report gains `persistent_issues`, `collector_errors`.
  2. **Flatline check built 12-12** (`NEVER_FLAT_SERIES`, warn only). Expect `grid_imbalance:flatline` until the 4h fix works, and `generation_mix:flatline`. **Fix pushed 12-12**: the collector published NL's ENTSO-E *Consumption* series as generation (first name match; ENTSO-E varies column order); now Aggregated only. Archive: `scripts/repair_genmix_nl.py`. Tell Augur. Check pending on tonight's run: NL gas in GW, and whether `actual_aggregated_missing` fires; both reach the persistent mail ~12-14. Next check: cross-source price agreement, then points per local day.
  3. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  4. `.claude/review-profile.md`: add `scripts/run_collection.sh` to the guarantee surfaces.
  5. `/update-drift` and `/audit-context` (neither run since 12-08).
  - Open: TenneT's 8/day quota resets at 00:00 UTC or rolls 24h? (`quota_remaining_day` in issue details). A slot retried for short ENTSO-E publishes TenneT degraded (accepted). A NED/GIE `partial_fetch_failed` streak is a real swallowed error, not noise.
  - Rulings (Jeroen): 12-11 GitHub schedule off, no fallback; nobody needs `publish-failure` issues (augur#49). 12-12 TenneT on the same key; FMEA in memory/, H/M/L, owner Jeroen; settlement 429 retry stays; persistent note in commit subjects is fine.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (2026-12-08: v1.51–v1.57 already in force via the user-global skills; `savepoint` adopted). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: `grid_imbalance` balance_delta synthesised. Cause re-measured 2026-12-12: not a 404 `balance-delta-high-res` caps one request at 4-6h (422 "Period out of bounds"); the collector asked for a day. **The key allows 8 calls/day (shared with sadalsuud, resets ~00:00 UTC): never probe it casually.** Fixed 12-12 (`22718dde`, 4h windows), unproven until a live run. Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
