# Memory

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

- **NEXT SESSION STARTS HERE (from 2026-12-19).** On "continue", in order:
  1. **Check the runs.** Slot 12-20 (Sunday 19:30) must be complete: 192 entsoe points, no mail after it. Slot 12-19 is expected short, with failure mails until Sunday evening (ENTSO-E has no NL prices for delivery day 12-19, nor, inferred, DE_LU sequence 1), but must carry real `balance_delta` if `~/.local/state/edh-collector/tennet_day.json` on sadalsuud was used (log: "Reusing the complete TenneT day"). The situla watcher sends at most one mail a morning. If slot 12-20 is short: diagnose first, and skip 2.
  2. **#34, agreed with Jeroen 12-19**: elspot fetches D and D+1 from the slot date (COLLECTION_DATE), not the wall clock. Check the schema/shape and span baselines (elspot 24 → 48 points); tell Augur via the issue.
  3. **Prune further** (Jeroen's standing ask: prune, thin, mechanize, retire). Run `/audit-context` (no `Last audit:` yet; add one); vibe or codex drafts and reviews the cuts, a fresh reader compares old and new. Next: CLAUDE.md 11.3k chars, `project_active_decisions.md` 7k, `fmea.md`.
  4. **#103**: watch augur#51 (the 11 uncertain onshore-only files, H16).
  5. **Next quality check** (`memory/fmea.md`): points per local day.
  6. **#106, decided by Jeroen 12-19: remove it all**: the `alert` job in `collect-data.yml`, `alerting-selfcheck.yml`, `scripts/smoketest_alerting.sh`, and their mentions (CLAUDE.md, docs, tests, review profile). The field-drift alerting in `collect-data.yml` is separate: not decided. Pages is already off (404, checked 12-19). Small: may go before 3.
  7. **Keys**: leftovers in private auto-memory `exposed-api-keys`. Never detail keys here.
  - A NED/GIE `partial_fetch_failed` streak is a real swallowed error, not noise (single GIE days failed on 12-18/19).
  - **Vibe, decided 12-19: set it up, before ~12-26** (Codex lapses): `local/vibe-home/config.toml` as infra prescribes (`ai-tooling/stack.md` rule 1; other repos have one), then review the #34 change with both Vibe and Codex. Standing claim: `edh-vibe-standing`, max USD 2 per run.
- Present-empty guard rollout (#42) → `memory/archive/work-item-present-empty-guard-rollout.md` [DORMANT, archived 2026-11-24; reopens on the next graced-empty run that publishes].

## Current State

- **Pipeline (since 2026-12-11)**: sadalsuud, `edh-collect.timer` at 19:30 Dutch time (`scripts/run_collection.sh`); hourly retries to 04:30, then 08:30, 12:30, 16:30. Failures come by mail; a watcher on situla mails at 06:15 if the slot is missing or short. The GitHub-cron era: H12 in the hypothesis archive.
- **Harness**: framework agent-ready-projects v1.57.0 (`/update-drift` 2026-12-13: current). `Reviewer model` declined; reason in `memory/project_active_decisions.md`.
- **Feeds**: 20 published <!-- verify: n=$(grep -c . scripts/published_feeds.txt); echo "published_feeds.txt lists $n feeds (claim 20)"; [ "$n" -eq 20 ] || exit 1 -->. The drift baseline can be lower for a day when a feed is absent. Schema 2.4.
- **Gates**: completeness, quality (`critical` blocks; warn-only checks include `flatline` and `day_ahead_price_agreement`), schema drift (blocks, runs before publish), span (warn + alert, #53). **Do not add a second blocking gate** — see CLAUDE.md.
- **Open issues**: `gh issue list`. Narrative before 10-05: `memory/archive/current-state-2026-10-05.md`.
- **Known degraded**: NL `generation_mix` history repaired 12-13 (#103); 11 onshore-only series left as published, uncertain (H16, augur#51). `grid_imbalance` balance_delta complete since slot 12-14, except 12-18 (zeros: retries spent the quota). **The key allows 8 balance-delta calls a UTC day, refused calls included, shared with sadalsuud: never probe it casually.**
