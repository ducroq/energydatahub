# Gotcha Log

<!-- Problem/fix journal: Capture -> Surface -> Promote -> Retire.
     NEW ENTRIES: 2-3 lines, the lesson and the action — no session narrative.
     Entries live below the two tables; append new ones at the end of the file.
     PROMOTE when an entry recurs 2-3 times; keep counting in Occurrences after
     promotion and put `[xN]` in the entry heading — a promoted pattern that recurs
     means the promotion did not take.
     RETIRE: mark [RESOLVED] and move to `memory/archive/gotcha-log-archive.md`;
     also archive entries >60 days old whose lesson is promoted or now a check.
     MECHANIZE: a review finding a script could have caught goes in `## Mechanized`
     (proposed -> live); /curate reads both tables. -->

## Promoted

Pattern + count + destination. Incident history per row: `memory/archive/gotcha-promoted-history-2026-11-24.md`; add new dates there too.

| Pattern | Occurrences (last) | Promoted to |
|---------|-------------------|-------------|
| Many collectors on one host → rate-limit / CDN cascades. Remedy includes `host_breaker_key` | 6 (2026-09-03) | `memory/project_active_decisions.md` |
| Parallel hard-coded registries keyed on one identifier drift apart | 3 (2026-12-12: the repair script's copied type list, caught in review) | `memory/project_active_decisions.md` |
| Silent quality-gate skip. **A check reports its DENOMINATOR (`M of N judged`), and tests assert it.** Recurred after promotion 5× | 8 (2026-12-12: both `grid_imbalance` flatline paths resolved to nothing, caught by replay) | `memory/project_active_decisions.md` |
| Warn-only bedding-in periods swallow real findings | 2 (2026-06-10) | `memory/project_active_decisions.md` |
| Data-driven within-feed shape churn → drift false positives; sampling fixed by `_merge_signatures`, cross-day churn by history-derived volatility. A field gone from a whole member is #79, not this | 7 (2026-11-17) | `memory/project_active_decisions.md` + `scripts/detect_schema_drift.py::derive_volatile_feeds` |
| Guard signal integrity: exercise known-good AND known-bad before trusting any guard or measurement — a grep and a `<!-- verify -->` probe ARE guards. Ablate (revert the predicate, delete the entry) and see red. Recurred after promotion (again 2026-12-13: a repair rule ran without its known-good case) | 5 (2026-12-13) | `memory/project_active_decisions.md` |
| History-derived classifiers learn only from recorded observations — and what the gate stops counting, the classifier keeps counting. A defect older than the window is learned as normal (balance_delta, `flatline`) | 3 (2026-12-12) | `memory/project_active_decisions.md` + `memory/hypothesis-log.md` H7 |

## Mechanized

Review findings turned into deterministic checks (agent-ready-projects v1.41.0). `proposed` = named, not built; `live` = runs; `retired` = check removed, with why.

| Date | Finding | Check (what it greps/parses/runs) | Lands in | Status |
|------|---------|-----------------------------------|----------|--------|
| 2026-10-28 | Published-dataset lists drift apart silently (c40a53b, #3) | AST of `data_fetcher.main` + workflow YAML; asserts dated save, current copy, sidecar and both workflow lists agree; published ⊆ `quality_datasets` (2 named exemptions) ⊆ `EXPECTED_DATA_TYPE` | `tests/unit/test_published_feed_registries.py` | live (6 ablations red) |
| 2026-12-10 | Files not meant to be public reached `docs/` (x3) | every tracked `docs/` file is a feed JSON or on an explicit list; no key-shaped string in any tracked `.md` | `tests/unit/test_publish_root.py` | live (ablated red) |

### Turning a checklist into a test inherits the checklist's blind spots (2026-10-28)
The #85 test first checked the lists the prose checklist named, and missed the one `docs/` actually reads: the copy to `data/<feed>.json`. The shrunk checklist also kept two steps that never existed in the code (`tasks.append`, a `fixed_count` unpack). Both were found by review, not by the test's own ablations, which only removed entries from lists already modelled. When mechanizing prose, trace from the consumer (what `docs/` copies) backwards, not from the prose forwards, and check every surviving prose step against the code.

### Peer sessions acted on a decision before it was final (2026-12-08) [x2]
**Problem**: Augur asked infra for the #67 dispatch timer; infra built and enabled it the same morning while this session, with Jeroen, chose three crons instead. Three sessions, three versions of "the plan"; Jeroen: "we are making things complicated". Again 2026-12-16: a peer relayed "Jeroen decided to stop"; asked directly, Jeroen chose the opposite.
**Fix**: before deciding anything that another session may be building, `ListAgents` and ask the owning session (infra) for its state; a peer message describes intent, not what exists. Tell every affected session the decision in one message. A relayed "stop" is safe to follow at once, but record it as relayed and let Jeroen confirm.

### Moving a job leaves its self-closing alarms behind (2026-12-11)
**Problem**: collection moved to sadalsuud, but `span-shortfall` and `publish-failure` issues are opened and closed only by `collect-data.yml`. #102 says it closes itself; it no longer can, and Augur's gate polled `publish-failure` (being retired, augur#49).
**Fix**: when a job moves, list what its old home opened, closed or deployed (issues, Pages, webhooks), and what reads each, before switching.

### A root cause asserted from one measurement was wrong twice (2026-12-12) [x2]
**Problem**: "upstream placeholders", then "Aggregated absent at collection time", were each written up as fact before a rival was ruled out. Again 2026-12-14: "burst limit, not day quota" went into code, memory and H15 from one header reading that did not add up (8 - 3 != 6); review caught it, now H17.
**Root cause**: one query per explanation; the evidence fitted several mechanisms. Repeated queries showed the column order varying.
**Fix**: a mechanism is established only by the measurement that separates it from the alternatives; until then write it as a hypothesis.

### A repair heuristic wrote to the archive before its scope was checked (2026-12-13)
**Problem**: a per-cell "nearer Consumption" rule rewrote 239 files, including genuine onshore-wind readings ENTSO-E had revised since; stopped and reverted before commit. A reviewer (codex) had named the edge; it got a reworded comment, not a measurement.
**Root cause**: the bug was per series (one wrong column per query) and the rule judged per cell; no dry-run scope check before writing.
**Fix**: before a repair writes, dry-run and check the touched set against the suspect set, and sample the changes by field. A reviewer's counterexample gets a run on real data, not a comment.

### Dropping a config entry changed a published metadata dict (2026-12-13)
**Problem**: removing two dead types from the genmix config would have dropped `metadata.type_names` keys, a shape change that blocks the publish.
**Fix**: before changing config that feeds metadata, run `compute_shape_signature` on a real file with the change applied (done here; the change was reverted to a comment).

### `pgrep -f` matched its own shell (2026-12-13)
**Problem**: a `while pgrep -f "codex exec"` wait loop never ended, and a later check printed "STILL RUNNING" for a process that had stopped.
**Fix**: `ps -eo pid,args | grep "[p]attern"`, or wait on the PID.

### Resumed a live peer session to message it (2026-12-13)
**Problem**: the Augur session was not in `ListAgents`, so `claude --resume <id> -p` was used to deliver a message; Jeroen: "it is running". Two processes on one transcript; stopped before it answered.
**Fix**: never resume a session to message it. Not reachable: a GitHub issue in the peer's repo is the route (augur#51 worked; Jeroen's call).

### The scratchpad ran out of quota halfway through a test (2026-12-16)
**Problem**: several full clones of this repo (1.2 GB each) hit `Disk quota exceeded` in the session scratchpad, though `df` shows free space; the remaining steps of the test failed for that reason, not for the one being tested.
**Fix**: put clones of this repo on the main disk, in `local/`, and remove them afterwards. `local/` is ignored here only through `.git/info/exclude`, so a fresh clone needs that line again.
