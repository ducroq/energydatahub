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
  1. **Did sadalsuud publish slot 2026-12-11?** First real publish, due 12-11 19:30 Dutch time (merged 672dd914). `git pull`, then `data/data_quality_report.json`: `slot_date` 2026-12-11, entsoe >= 184. If not: `ssh sadalsuud "cat ~/.local/state/edh-collector/last_status"`, and `scripts/systemd/README.md`. Never paste `collect.log`: it holds keys.
  2. **If it did**: check the situla mail timer ran at 06:15 (`systemctl --user list-timers edh-watch.timer`), then close #67; close #102 (its auto-close is dead). Keep #50 until H13's review. Then prune, only now because it is the fallback route: `collect-data.yml`'s dead `schedule` branches in slot-guard.
  3. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  4. **If it did, turn Pages off** (Jeroen decided 12-11): in one change remove the `deploy` job and Pages artifact steps from `collect-data.yml`, disable Pages, and fix the Pages lines in `CLAUDE.md`, `docs/CI_CD_SETUP.md`, `README.md`; close #73. Also drop `google-auth` and `google-api-python-client` from `requirements.txt` and the lock if unused (only `storage/`, now deleted, needed them; a lock change rebuilds sadalsuud's venv).
  5. `.claude/review-profile.md`: add `scripts/run_collection.sh` to the guarantee surfaces (the live gate path).
  6. `/update-drift` and `/audit-context` (neither run since 12-08).
  - Rulings (Jeroen, 12-11): GitHub schedule off, no hybrid, no GitHub fallback. Nobody needs `publish-failure` issues: Augur retires that probe (augur#49).
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (2026-12-08: v1.51–v1.57 already in force via the user-global skills; `savepoint` adopted). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: `grid_imbalance` balance_delta synthesised (TenneT endpoint 404 since 2026-06-08). Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
