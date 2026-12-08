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

- **NEXT SESSION STARTS HERE (2026-12-08 handoff).** On "continue", in order:
  1. **Read-surface pass 5** → `memory/work-items/read-surface-thinning.md` Next action (thin `project_active_decisions.md`, CLAUDE.md Before-You-Start rows; mechanize `buurt_locations`). Jeroen wants prune/thin/mechanize/retire pushed hard.
  2. **H12 check** (3 crons + `slot-guard`, `749fb233`): run its Method on the slots so far; review-by 12-15. Augur's session had ended before hearing of the merge: tell the next Augur session (`ListAgents`), else Jeroen. Tell infra if a slot misses (timer decision ~12-14).
  3. **Overdue hypotheses**: H7 (since 11-20), H10 decision (keyed Open-Meteo vs quota-429 grace; since 11-28).
  4. **PR #76** (Dependabot actions bumps): read checkout v6/v7 breaking changes, merge right AFTER a scheduled run publishes. Stale remote branches: confirm merged, ask before deleting.
  5. **#79** (2 lost publishes), **#91** (9 feeds lack a severity).
- Read-surface thinning → `memory/work-items/read-surface-thinning.md` [in progress; passes 1–3 done, gotcha retire done 2026-11-18].
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline**: three crons `23 13` / `47 14` / `11 16` UTC for one daily slot + `workflow_dispatch` (dated now − 13:23), since 2026-12-08 (H12). `slot-guard` skips a scheduled run whose slot `main`'s `data_quality_report.json` already holds complete (`slot_date`, entsoe ≥ 184) or a newer slot. Cron lag 11-24 → 12-08: 2.5–22.5h. Off-host dispatch timer (#67, `edh-dispatch.timer`, sadalsuud) built but DISABLED; Jeroen decides ~12-14. Last failures: 11-20 `44829093119` (H10), 11-17 `44197847187` (#79).
- **Harness**: framework agent-ready-projects v1.50.0 (2026-10-28). `Reviewer model` declined; reason in `memory/project_active_decisions.md`. Session: `memory/archive/project_session_2026_10_28.md`. `CLAUDE.md` 13.8k chars after read-surface pass 2.
- **Feeds**: 20 in the committed baseline <!-- verify: n=$(git show origin/main:data/_shape_signatures.json | python -c "import json,sys; print(len(json.load(sys.stdin)['feeds']))"); echo "committed baseline carries $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md CI/CD row.
- **Open issues**: 25 on 2026-12-08 <!-- verify: n=$(gh issue list --state open --limit 500 --json number | jq length); echo "open=$n (claim 25 on 2026-12-08)"; [ "$n" -eq 25 ] || exit 1 -->. Auto-alert issues self-close on recovery: #102 (span shortfall: solar_forecast_buurt 15d/16d on the 03:02Z late run of the 12-07 slot) is open. Per-issue narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: `grid_imbalance` balance_delta synthesised (TenneT endpoint 404 since 2026-06-08). Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
