# Memory

<!-- NOT loaded automatically (agent-ready-projects v1.20.0). This file sits
     below the auto-loading cliff. The `Picking up where the last session left
     off` row in CLAUDE.md's "Before You Start" table is what brings it into a
     session; if that row is removed or made vague, nothing here is ever read,
     and the failure is SILENT — an index that was never loaded looks exactly
     like one with nothing to say. (Claude Code auto-loads a USER-LEVEL memory directory at
     ~/.claude/projects/<slug>/memory/ — for this project it exists and holds
     per-topic files but NO MEMORY.md, so nothing there shadows this file.
     Same mechanism, different tree. A CLAUDE.md `@memory/MEMORY.md` import would genuinely
     auto-load this one — a deliberate trade of context budget for
     reliability, not the default here.)

     Keep lean — navigational index only; it is read in full whenever it is
     reached. Deep knowledge lives in topic files (linked below). Reference
     paths and architecture live in CLAUDE.md, not here.

     END-OF-SESSION CURATION (~5 min):
     1. Review gotcha-log for recurring patterns — promote them here or to topic files
     2. Check if any entries below are stale — retire them
     3. Update "Current State" to reflect what shipped or changed
     4. Update the savepoint of any work item still in flight (memory/work-items/)
     Monthly: audit everything. Prune as much as you add.

     WORK ITEMS: anything spanning more than two sessions gets a file in
     memory/work-items/ and a one-line pointer in the "In flight" list below:
       - [Short description] → memory/work-items/slug.md [in progress]
     Mark it [done] or remove it when the Outcome section is filled in. -->

## Topic Files

| File | When to load | Key insight |
|------|-------------|-------------|
| `memory/gotcha-log.md` | Stuck or debugging | Open problem-fix entries + Promoted/Mechanized tables. Resolved ones: `memory/archive/gotcha-log-archive.md` |
| `memory/hypothesis-log.md` | Before acting on a "probably transient / probably safe" belief | Open positions with the method that would settle them. Dormant (H6, H8) and resolved (incl. H5: #9 git-as-archive **accepted, do not re-raise on size alone**): `memory/archive/hypothesis-log-resolved.md` |
| `memory/project_active_decisions.md` | Changing a severity, adding a collector on a shared host, adding a registry entry, building or loosening a guard | Standing decisions + promoted patterns. **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them** |
| `memory/project_data_backfill_gaps.md` | Outage recovery, prioritising manual runs | Which collectors can backfill vs lose data permanently. Tool: `scripts/backfill_missed_run.py` |
| `memory/project_actions_optimization.md` | Adding workflows or scheduled triggers | Account-wide 3k min/month budget, what we cut to fit |
| `memory/project_entsoe_old_files.md` | Touching pre-Oct-2025 historical files | 26 files have malformed timestamps; skip them unless fixing root cause |
| `memory/project_published_dataset_checklist.md` | Wiring a new collector into the publish set | The wiring `tests/unit/test_published_feed_registries.py` cannot see |
| `memory/archive/README.md` | A symptom or decision has history | Session retrospectives (index), resolved gotchas/hypotheses, the pre-2026-10-05 Current State |

## In flight

<!-- One line per active work item. Empty is a valid state — do not invent entries. -->

- **NEXT SESSION STARTS HERE (2026-12-08 evening handoff).** On "continue", in order:
  1. **KEY LEAK (found 2026-12-08)**: the public Pages `energy_data_fetcher.log` carried the ENTSO-E `securityToken` (entsoe-py DEBUG params) and the Alpha Vantage `apikey`; old `gh-pages` deploy commits hold logs too. Publishing stopped in `7f17aae7` (the live copy disappears on the next deploy). Ask Jeroen whether both keys are rotated and the GH secrets + `secrets.ini` updated; whether `gh-pages` (stale since the 07-06 switch to workflow deploys) may be deleted.
  2. **H12 check** (3 crons + `slot-guard`): run its Method on the slots so far; review-by 12-15. Tell Augur (`ListAgents`, else Jeroen) about the guard AND that #79 shipped (a one-zone actuals loss now publishes, tagged; nothing Augur reads changes). Tell infra if a slot misses (timer decision ~12-14).
  3. **First run with #79 + the log removal**: confirm the drift step's `field_drift` output and no `*.log` under the deployed site.
  4. **PR #76** (Dependabot): breaking changes read 2026-12-08, none apply; merge right AFTER a scheduled run publishes, watch the next run's `git push`. Stale remote branches: ask before deleting.
  5. **H10**: keyed endpoint built (`1445bb88`), inert until Jeroen adds secret `OPENMETEO_API_KEY`.
  6. **Read-surface pass 7** → `memory/work-items/read-surface-thinning.md` Next action.
- Read-surface thinning → `memory/work-items/read-surface-thinning.md` [in progress; passes 1–6 done 2026-12-08].
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline**: three crons `23 13` / `47 14` / `11 16` UTC for one daily slot + `workflow_dispatch` (dated now − 13:23), since 2026-12-08 (H12). `slot-guard` skips a scheduled run whose slot `main`'s `data_quality_report.json` already holds complete (`slot_date`, entsoe ≥ 184) or a newer slot. Cron lag 11-24 → 12-08: 2.5–22.5h. Off-host dispatch timer (#67, `edh-dispatch.timer`, sadalsuud) built but DISABLED; Jeroen decides ~12-14. Last failures: 11-20 `44829093119` (H10), 11-17 `44197847187` (#79).
- **Harness**: framework agent-ready-projects v1.57.0 (2026-12-08: v1.51–v1.57 already in force via the user-global skills; `savepoint` adopted). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 in the committed baseline <!-- verify: n=$(git show origin/main:data/_shape_signatures.json | python -c "import json,sys; print(len(json.load(sys.stdin)['feeds']))"); echo "committed baseline carries $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md CI/CD row.
- **Open issues**: 25 on 2026-12-08 <!-- verify: n=$(gh issue list --state open --limit 500 --json number | jq length); echo "open=$n (claim 25 on 2026-12-08)"; [ "$n" -eq 25 ] || exit 1 -->. Auto-alert issues self-close on recovery: #102 (span shortfall: solar_forecast_buurt 15d/16d on the 03:02Z late run of the 12-07 slot) is open. Per-issue narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: `grid_imbalance` balance_delta synthesised (TenneT endpoint 404 since 2026-06-08). Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
