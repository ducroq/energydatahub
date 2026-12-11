# Memory

<!-- NOT auto-loaded: only the first "Before You Start" row in CLAUDE.md brings this in.
     The user-level MEMORY.md (~/.claude/projects/...) is a separate, auto-loaded index.
     Navigational index only, read in full. PUBLIC repo: no key or personal-data detail here. -->

## Topic Files

| File | When to load | Key insight |
|------|-------------|-------------|
| `memory/gotcha-log.md` | Stuck or debugging | Open problem-fix entries + Promoted/Mechanized tables. Resolved ones: `memory/archive/gotcha-log-archive.md` |
| `memory/hypothesis-log.md` | Before acting on a "probably transient / probably safe" belief | Open positions with the method that would settle them. Dormant (H6, H7, H8, H10) and resolved (incl. H5: #9 git-as-archive **accepted, do not re-raise on size alone**): `memory/archive/hypothesis-log-resolved.md` |
| `memory/project_active_decisions.md` | Changing a severity, adding a collector on a shared host, adding a registry entry, building or loosening a guard | Standing decisions + promoted patterns. **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them** |
| `memory/project_data_backfill_gaps.md` | Outage recovery, prioritising manual runs | Which collectors can backfill vs lose data permanently. Tool: `scripts/backfill_missed_run.py` |
| `memory/project_actions_optimization.md` | Adding workflows or scheduled triggers | Account-wide 3k min/month budget, what we cut to fit |
| `memory/project_entsoe_old_files.md` | Touching pre-Oct-2025 historical files | 26 files have malformed timestamps; skip them unless fixing root cause |
| `memory/project_published_dataset_checklist.md` | Wiring a new collector into the publish set | The wiring `tests/unit/test_published_feed_registries.py` cannot see |
| `memory/archive/README.md` | A symptom or decision has history | Session retrospectives (index), resolved gotchas/hypotheses, the pre-2026-10-05 Current State |

## In flight

<!-- One line per active work item. Empty is a valid state — do not invent entries. -->

- **NEXT SESSION STARTS HERE (2026-12-11 savepoint).** On "continue", in order:
  1. **EDH moves to sadalsuud; the Augur session builds it. WAIT (Jeroen 12-11: "ok, we'll wait").** Worktree `../energydatahub-sadalsuud`, branch `feat/sadalsuud-collection`. Until it lands: do not edit `collect-data.yml` or start a second port (agreed with Augur). At 12-11 10:34Z: not live, unmerged, no active timer, GitHub cron still on. First step: re-check that state.
     - Rulings: GitHub schedule off on day one, no hybrid, no wait for augur#40 (Jeroen, relayed by Augur 12-11); no GitHub fallback (Jeroen, here, 12-11). Reason: a slot stays collectable 13:23Z → 13:23Z next day, so hourly retries cover all but a near-day outage.
     - Asked of Augur, no reply yet: hourly retry required, also after a run that started and failed, with capped attempts; ask Jeroen before go-live; say at go-live that no off-host dead-man check exists (not discussed with Jeroen); repoint the two FyE harvest scripts from Pages to raw first (Pages deploys only from `collect-data.yml`); keep the `publish-failure` label working (`wait_for_edh.sh` reads it).
     - At go-live here: rewrite the CI/CD, architecture and manual-run rows in `CLAUDE.md`; close #67, review #50.
  2. **Keys**: mostly done 12-11; leftovers in private auto-memory `exposed-api-keys`. Never detail keys here. Check that the first collection run after 12-11 09:30Z collects `entsoe`.
  3. **Tell Augur** #79 shipped (a one-zone actuals loss now publishes, tagged; nothing they read changes).
  4. **Jeroen decides**: delete stale remote branches (`dev`, `backup-before-cleanup`, `feature/local-forecasting`: merged; `fix/entsoe-upstream-nodata-38`, `dependabot/...7abc61ca0f`: 1 unmerged commit each, the latter squash-merged as #76)? Optional `OPENMETEO_API_KEY` (#58; the move may remove the need).
  5. `/update-drift` (not run 12-10 or 12-11).
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`). GitHub's crons are gone. Before that: three crons `23 13` / `47 14` / `11 16` UTC + `workflow_dispatch` (dated now − 13:23), since 2026-12-08 (H12). `slot-guard` skips a scheduled run whose slot `main`'s `data_quality_report.json` already holds complete (`slot_date`, entsoe ≥ 184) or a newer slot. Cron lag 11-24 → 12-08: 2.5–22.5h. Crons lag together, so three buy no more than one (H12 resolved NO, 12-10). Off-host timer rejected for good (#67): EDH runs wholly in GitHub or wholly outside it. Last failures: 11-20 `44829093119` (H10), 11-17 `44197847187` (#79).
- **Harness**: framework agent-ready-projects v1.57.0 (2026-12-08: v1.51–v1.57 already in force via the user-global skills; `savepoint` adopted). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 in the committed baseline <!-- verify: n=$(git show origin/main:data/_shape_signatures.json | python -c "import json,sys; print(len(json.load(sys.stdin)['feeds']))"); echo "committed baseline carries $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md CI/CD row.
- **Open issues**: `gh issue list`. Auto-alert issues self-close on recovery (#102 span shortfall open since 12-08). Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: `grid_imbalance` balance_delta synthesised (TenneT endpoint 404 since 2026-06-08). Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
