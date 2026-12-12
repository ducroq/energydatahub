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
| `memory/archive/README.md` | A symptom or decision has history | Session retrospectives (index), resolved gotchas/hypotheses, the pre-2026-10-05 Current State |

## In flight

<!-- One line per active work item. Empty is a valid state — do not invent entries. -->

- **NEXT SESSION STARTS HERE (2026-12-11 wrap-up).** On "continue", in order:
  1-2. DONE 12-12: slot 2026-12-11 published (entsoe 192), situla watcher passed, #67 and #102 closed, slot-guard and the schedule-only span-issue steps removed from `collect-data.yml`.
  3. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  4. DONE 12-12: Pages deploy removed, Pages disabled, google libs dropped (sadalsuud rebuilds its venv on the next run: check it published).
  5. `.claude/review-profile.md`: add `scripts/run_collection.sh` to the guarantee surfaces (the live gate path).
  6. `/update-drift` and `/audit-context` (neither run since 12-08).
  - Rulings (Jeroen, 12-11): GitHub schedule off, no hybrid, no GitHub fallback. Nobody needs `publish-failure` issues: Augur retires that probe (augur#49).
- **Data-quality visibility (12-12)**, from a 3-agent review (industry practice, FMEA, own audit): items 1+2 done (persistent-issue streak + mail, upstream error detail, all feeds). TenneT window fix DONE 12-12 (6 UTC windows of 4h, 15-min means, stop at first failure, coverage denominator); **first proof: the 12-13 run's `grid_imbalance` metadata `balance_delta_status` = complete and no `balance_delta_*` issue**. Open: (a) does the 8/day quota reset at 00:00 UTC or roll over 24h? `quota_remaining_day` in the issue details measures it; (b) a slot retried for short ENTSO-E is a full extra run, so it publishes TenneT degraded (accepted); (c) settlement 429 still retries, pinned by `test_429_does_not_raise_non_retryable`: ask Jeroen before changing. Next: 3 known-degraded entries expire, 4 flatline/zero-share check, 5 remaining silent fallbacks (`tennet.py` imbalance_price 0.0, `entsoe_flows` `.get(…, 0.0)`), 6 a real FMEA table (the backtest is FMEA in name only). Rulings (Jeroen, 12-12): TenneT fixed on the SAME key (no second key; 1 spare call/day), then item 4, FMEA made real (not renamed), persistent note in commit subjects is fine. First check: `persistent_issues` in the report after 3 slots; a NED/GIE `partial_fetch_failed` streak is a real swallowed error, not noise.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (2026-12-08: v1.51–v1.57 already in force via the user-global skills; `savepoint` adopted). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: `grid_imbalance` balance_delta synthesised. Cause re-measured 2026-12-12: not a 404 (fix shipped 12-12, unproven until a live run). `balance-delta-high-res` caps one request at 4-6h (422 "Period out of bounds") and the collector asks for a day. **The key allows 8 calls/day (shared with sadalsuud, resets ~00:00 UTC): never probe it casually.** Fix pending. Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
