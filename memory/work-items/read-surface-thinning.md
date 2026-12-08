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

**Next action**: (1) `memory/project_active_decisions.md` (11.6k, the largest topic file): retire decisions a test enforces, thin the rest to rule + pointer; survival check + fresh-reader comparison per curate Step 0.6; (2) CLAUDE.md (14.1k): the Before You Start rows for CI/CD, data quality and the hook are still paragraphs; cut to pointer + one "do not"; (3) mechanize: hoist `buurt_locations` so `scripts/backfill_missed_run.py` imports it (or a test asserting they match); (4) retire: gotcha entries > 60 days whose lesson is promoted or a check; hypotheses open past two review dates (H7) → decide or dormant.

## Decisions

- Pass 1 was moves only, so nothing could be lost. Pass 2 rewrites, so it needs the survival
  check before and after.
- Archive lives at `memory/archive/`, which curate's Step 0 measurement already excludes.

## Open Questions

- Is ~8k the right MEMORY.md ceiling, or should it be index-only (pointers, no state)?

## Outcome

_(fill when done)_
