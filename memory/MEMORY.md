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

- **NEXT SESSION STARTS HERE (from 2026-12-12).** On "continue", in order:
  1. **Check the 12-12 and 12-13 runs.** 12-12 is the first on the NL fix (`66471ef3`) and the `flatline` check: NL gas in GW, not tens of MW; note whether `actual_aggregated_missing` fires (H14). TenneT likely missing on 12-12 (quota spent probing). 12-13: `balance_delta_status` = complete and no `balance_delta_*` / `flatline:balance_delta` proves the 4h-window fix. Every `flatline:*` key gets a cause (H15).
  2. **Repair the NL archive (#103).** `venv/bin/python scripts/repair_genmix_nl.py --dry-run` first (one ENTSO-E fetch per file, 272 files, slow; `--since YYMMDD` resumes), then run it, `git add -f data/*_generation_mix.json`, commit. Dry-run 2026-12-13: 67 files, 12,828 cells, 0 fetch failures. Then comment on augur#51 so Augur re-consolidates NL generation.
  3. **Prune the read surface** (Jeroen 12-12: thin, mechanize, retire). CLAUDE.md 12.6 KB is next; candidates: rows a hook or test already enforces, history in the Architecture notes. Mechanize: the edit hook times out on unmapped files and calls it a failure (gotcha log). Run `/audit-context` and `/update-drift` (neither since 12-08).
  4. **Next quality check** (`memory/fmea.md`): points per local day (price agreement built 12-13, first live run 12-13). `epex` (api.awattar.at = AT) and `entsoe_de` are labelled `country_code: NL`: relabel once augur#51 raises no objection, with a date announced there.
  5. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - Open: TenneT's 8/day quota resets at 00:00 UTC or rolls 24h? (`quota_remaining_day` in issue details). A NED/GIE `partial_fetch_failed` streak is a real swallowed error. Never published: 3 generation types (#104, a schema decision).
  - Rulings (Jeroen): 12-11 GitHub schedule off, no fallback; no `publish-failure` issues (augur#49). 12-12 TenneT on the same key; FMEA in memory/, H/M/L, owner Jeroen; settlement 429 retry stays; a slot retried for short ENTSO-E publishes TenneT degraded (accepted); persistent note in commit subjects is fine.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (2026-12-08: v1.51–v1.57 already in force via the user-global skills; `savepoint` adopted). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history carries Consumption as generation until #103's repair runs. `grid_imbalance` balance_delta synthesised. Cause re-measured 2026-12-12: not a 404 `balance-delta-high-res` caps one request at 4-6h (422 "Period out of bounds"); the collector asked for a day. **The key allows 8 calls/day (shared with sadalsuud, resets ~00:00 UTC): never probe it casually.** Fixed 12-12 (`22718dde`, 4h windows), unproven until a live run. Weekend market staleness fixed by the 96h override (`2fdad76`, #36 closed, H4 resolved).
