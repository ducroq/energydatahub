# Read-surface thinning — prune, mechanize, retire

## What & Why

Every session pays to read `CLAUDE.md` (auto-loaded) and `memory/MEMORY.md` (read
via the Before-You-Start row), and `/curate` measures the whole `memory/` corpus.
On 2026-10-05 these were well past their budgets, all measured in characters (`wc -m`):

| Surface | 2026-10-05 before | 2026-10-06 (after pass 2) | Target |
|---|---|---|---|
| `memory/` corpus (curate Step 0, excl. `archive/`) | 305,787 | 103,508 after pass 2 | < 300k hard, aim ~150k |
| `CLAUDE.md` (auto-loaded) | 37,636 | 13,764 after pass 2 | ≤ 15k flag; template ~6k |
| `memory/MEMORY.md` (read every session) | 40,123 | ~7.0k | ≤ ~8k |

The user asked for this directly: "Large Read surface → we need to start pruning,
thinning, mechanizing, retiring!" (2026-10-05).

## Current Status

**Pass 1 done 2026-10-05 (lossless moves only, nothing deleted):**
- Session retrospectives, `gotcha-log-archive.md` → `memory/archive/` (index in `memory/archive/README.md`).
- 25 `[RESOLVED]` gotcha entries → `memory/archive/gotcha-log-archive.md` (log 99.6k → 49.1k).
- Resolved hypotheses H1/H3/H5/H9 → `memory/archive/hypothesis-log-resolved.md` (log 46k → 33k).
- MEMORY.md Current State (20.7k of session narrative) → `memory/archive/current-state-2026-10-05.md`;
  Active Decisions (10.2k) → `memory/project_active_decisions.md` (on-demand topic file).

**Pass 2 done 2026-10-06:** `CLAUDE.md` 38,271 → ~13.8k chars (`wc -m`), under the 15k flag. Original
verbatim in `memory/archive/claude-md-2026-10-06.md`. Survival check run: every Hard Constraint line
`grep -F`-found, both `<!-- verify -->` probes kept and run (955 tests collected; hook exit 0).
Also: 7 gotcha entries archived (log 50.1k → 40.6k), H6/H8 dormant → archive (hypothesis log 31.7k → 24.0k),
both log headers thinned, `## Mechanized` table added (framework v1.41.0).

**Pass 3, 2026-10-28:** #85 mechanized — `tests/unit/test_published_feed_registries.py` (6 ablations red), checklist shrunk to what the test cannot see.

Open hypotheses thinned: `memory/hypothesis-log.md` 24,013 → ~3.7k chars, dated reviews verbatim in `memory/archive/hypothesis-history-2026-10-28.md`. H10 reviewed (22/22 runs published since `a1a944e`).

**Pass 3 retire, 2026-11-18:** 32 gotcha entries dated 2026-08-08 → 2026-09-10 moved verbatim to `memory/archive/gotcha-log-archive.md` (log 42,198 → ~12.5k chars). Moved by age, not judged one by one: their recurring lessons are in the Promoted table. `memory/` corpus excl. archive: 84,394 before this pass.

**Pass 4, 2026-11-24:** Promoted table thinned to pattern + count + destination (full cells → `memory/archive/gotcha-promoted-history-2026-11-24.md`); 3 promoted 09-21 gotchas retired; dormant `present-empty-guard-rollout.md` (9.4k) archived. Gotcha log 12.8k → ~5.8k chars; `memory/` excl. archive 56.7k → 40394 chars.

**Pass 4b, 2026-12-08 (curate):** H11 → archive; 2 gotchas retired (one resolved, one now a verify-runner check); MEMORY.md handoff block rewritten (7.5k → ~6.7k); this file's finished pass-2 plan deleted (it is in git history). `memory/` excl. archive: 41,870 chars before this pass.

**Pass 5, 2026-12-08:** `project_active_decisions.md` 11.6k → ~5.5k (rule + pointer; original verbatim in `memory/archive/project_active_decisions-2026-12-08.md`; fresh reader: 0 lost/weakened). CLAUDE.md CI/CD + data-quality rows and the three test/hook Hard Constraints thinned, 14.4k → ~13.7k (fresh reader: 1 weakened, restored). `BUURT_LOCATIONS` hoisted to `data_fetcher.py` module level and imported by `scripts/backfill_missed_run.py` (duplicate gone). H7 → dormant. Two gotchas > 60 days (09-21, 10-05) kept: lessons not promoted anywhere.

**Pass 6, 2026-12-08:** CLAUDE.md Architecture block cut to the non-obvious, 13.7k → ~12.4k (fresh reader: 2 minor weakenings, restored).

**Pass 7, 2026-12-10:** hook break/restore recipe moved from CLAUDE.md into the hook's docstring (CLAUDE.md 12,483 → 12,016 chars); 09-21 and 10-05 gotchas promoted to `project_active_decisions.md` § guards, verbatim in the gotcha archive.

**Pass 8, 2026-12-10:** H10 → dormant, H2 review thinned, MEMORY.md header comment cut, hand-kept issue count retired, 13 obsolete files removed from `docs/`.

## Decisions

- Pass 1 was moves only, so nothing could be lost. Pass 2 rewrites, so it needs the survival
  check before and after.
- Archive lives at `memory/archive/`, which curate's Step 0 measurement already excludes.

## Open Questions

- Is ~8k the right MEMORY.md ceiling, or should it be index-only (pointers, no state)?

## Outcome

_(fill when done)_
