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

- **NEXT SESSION STARTS HERE (from 2026-12-14).** On "continue", in order:
  1. **Check the runs since 12-14** (12-14 was the first with the TenneT burst retry, `1920f979`; H17 is due 12-21). In `data/data_quality_report.json`, grid_imbalance: `balance_delta_status` `complete`, or `balance_delta_partial.details` with `rate_limit_headers` (the 429's own) and `burst_retries`. Those settle H17; then update #105 (Augur's question, answered 12-14). No `value_range` on grid_imbalance expected (per-field bounds, `imbalance_price` +-15000). Tally H14, H15.
  2. **Prune the read surface** (Jeroen, twice: prune, thin, mechanize, retire). Run `/audit-context` first (no `Last audit:` line yet; add one), vibe for the draft, codex/vibe to review cuts. 2026-12-14: memory 37.4k chars; `gotcha-log.md` 7.5k, `fmea.md` 7.1k, `project_active_decisions.md` 6.5k, `hypothesis-log.md` 5.8k, this file 5.7k; CLAUDE.md 11.3k. Retire candidates: gotcha entries whose lesson is promoted, the Rulings line below (move to `project_active_decisions.md`).
  3. **#103**: watch augur#51 (re-consolidation; the 11 uncertain onshore-only files).
  4. **Next quality check** (`memory/fmea.md`): points per local day.
  5. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - Open: TenneT day quota: really 8 (12-13 read 6 left after 3 calls)? Resets 00:00 UTC or rolling? A NED/GIE `partial_fetch_failed` streak is a real swallowed error.
  - Rulings (Jeroen): 12-14 `imbalance_price` bound +-15000; burst retry kept (one extra call, TenneT up to ~12 min slower). 12-13 epex AT / entsoe_de DE_LU; #104 closed (hydro types kept); #103 repairs only known-bug files. 12-11 GitHub schedule off, no fallback; no `publish-failure` issues (augur#49). 12-12 TenneT on the same key; FMEA in memory/, H/M/L, owner Jeroen; settlement 429 retry stays; short-ENTSO-E slot retries degrading TenneT accepted; persistent note in commit subjects is fine.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (`/update-drift` 2026-12-13: current). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks; warn-only checks include `flatline` and `day_ahead_price_agreement`), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history repaired 12-13 (#103); 11 onshore-only series left as published, uncertain (H16, augur#51). `grid_imbalance` balance_delta `partial`: 4h windows (`375287fe`, the 422 "Period out of bounds" fix) proven 12-13; a 429 then stopped it after 2 of 6 (H17). **The key allows 8 calls/day (shared with sadalsuud; reset rule open): never probe it casually.**
