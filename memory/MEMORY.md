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
  1. **Check the 12-14 run** for the TenneT burst retry. 12-13 run checked: labels right (epex AT, entsoe_de DE_LU), no `day_ahead_price_agreement`, but balance_delta `partial` 2/6: settlement + 2 windows passed in 1 s, the 3rd got a 429 67 ms later; last `Remaining-Day` seen 6. Burst limit, not day quota, is H17, unsettled. 12-14: a 429 whose own headers show quota left gets one retry per run, then paced windows (max 8 calls); the issue records the 429's `rate_limit_headers`. Read them: they settle H17. Also fixed: `value_range` held balance_delta (MW) to the price band (per-field `GRID_IMBALANCE_FIELD_RANGES`). `imbalance_price` history reaches [-3895, 15000] against a [-500, 10000] bound: loosening it is Jeroen's call.
  2. **#103 done** (e9d6acff + c6797e6e, 68 files): watch augur#51 for Augur's re-consolidation and its call on the 11 uncertain onshore-only files listed there.
  3. **Next quality check** (`memory/fmea.md`): points per local day.
  4. **Prune the read surface** (Jeroen: prune, thin, mechanize, retire). Run `/audit-context` first (no `Last audit:` line yet; add one). Memory read surface 2026-12-13: ~35k chars; largest `gotcha-log.md` 7.5k, `fmea.md` 7.1k, `project_active_decisions.md` 6.5k, `hypothesis-log.md` 5.8k. CLAUDE.md 11.4 KB (thinned 12-13). Use vibe for the audit draft, codex/vibe to review cuts.
  5. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - Open: TenneT's 8/day quota resets at 00:00 UTC or rolls 24h? (`quota_remaining_day` in issue details). A NED/GIE `partial_fetch_failed` streak is a real swallowed error.
  - Rulings (Jeroen): 12-13 relabel epex AT / entsoe_de DE_LU done; #104 closed (hydro types kept: removing them is drift); #103 repairs only known-bug files. 12-11 GitHub schedule off, no fallback; no `publish-failure` issues (augur#49). 12-12 TenneT on the same key; FMEA in memory/, H/M/L, owner Jeroen; settlement 429 retry stays; a slot retried for short ENTSO-E publishes TenneT degraded (accepted); persistent note in commit subjects is fine.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (`/update-drift` 2026-12-13: current). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks; warn-only checks include `flatline` and `day_ahead_price_agreement`), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history repaired 12-13 (#103); 11 onshore-only series left as published, uncertain (H16, augur#51). `grid_imbalance` balance_delta `partial`: 4h windows (`22718dde`, the 422 "Period out of bounds" fix) proven 12-13; a 429 then stopped it after 2 of 6 (H17). **The key allows 8 calls/day (shared with sadalsuud; reset rule open): never probe it casually.**
