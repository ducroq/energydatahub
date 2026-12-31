# Gotcha Log

<!-- Problem/fix journal: Capture -> Surface -> Promote -> Retire.
     NEW ENTRIES: `### Title (date)` + **Problem**/**Root cause**/**Fix**, 2-3 lines, at the end.
     At /curate an entry becomes one line under Open lessons; its full text moves to the archive.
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
| Many collectors on one host → rate-limit / CDN cascades. | 6 (2026-09-03) | `memory/project_active_decisions.md` |
| Parallel hard-coded registries keyed on one identifier drift apart | 3 (2026-12-12) | `memory/project_active_decisions.md`; checked by the two registry tests below |
| Silent quality-gate skip. A check reports its denominator. Recurred after promotion 5× | 8 (2026-12-12) | `memory/project_active_decisions.md` |
| Warn-only bedding-in periods swallow real findings | 2 (2026-06-10) | `memory/project_active_decisions.md` |
| Data-driven within-feed shape churn → drift false positives. A field gone from a whole member is #79, not this | 8 (2026-12-26) | `memory/project_active_decisions.md` + `scripts/detect_schema_drift.py::derive_volatile_feeds` |
| Guard signal integrity: exercise known-good AND known-bad before trusting any guard or measurement; a grep and a verify probe are guards too. Recurred after promotion 6x | 7 (2026-12-28: a drift test without the issue list a degraded run adds, a range test at x1000 only) | `memory/project_active_decisions.md` |
| History-derived classifiers learn only from recorded observations — and what the gate stops counting, the classifier keeps counting. A defect older than the window is learned as normal (balance_delta, `flatline`) | 3 (2026-12-12) | `memory/project_active_decisions.md` + `memory/hypothesis-log.md` H7 |

## Mechanized

Review findings turned into deterministic checks (agent-ready-projects v1.41.0). `proposed` = named, not built; `live` = runs; `retired` = check removed, with why.

| Date | Finding | Check (what it greps/parses/runs) | Lands in | Status |
|------|---------|-----------------------------------|----------|--------|
| 2026-10-28 | Published-dataset lists drift apart silently (c40a53b, #3) | AST of `data_fetcher.main` + workflow YAML; asserts dated save, current copy, sidecar and both workflow lists agree; published ⊆ `quality_datasets` (2 named exemptions) ⊆ `EXPECTED_DATA_TYPE` | `tests/unit/test_published_feed_registries.py` | live (6 ablations red) |
| 2026-12-23 | A split test run named `tests/manual/` and spent TenneT's day quota; `test_circuit_breaker_real_api` hung on live ENTSO-E (12-19) | the runner never names either and compares its count with pytest's; the tests under `tests/manual/` skip without `EDH_LIVE_TESTS=1` | `scripts/run_tests.sh`, `tests/manual/conftest.py` | live (seeded failure red) |
| 2026-12-27 | A drift block leaves only two hashes; finding the lost field took a hand-written search | drops fields from the published signature until the hash matches | `scripts/explain_shape_hash.py` | live (12-26 incident as test) |
| 2026-12-29 | A feed of like members left out of the drift registries blocks every feed on its first dropout (#44) | reads the committed sidecar; each such feed is registered or exempt with a reason | `tests/unit/test_member_registries.py` | live (7 ablations red) |
| 2026-12-10 | Files not meant to be public reached `docs/` (x3) | every tracked `docs/` file is a feed JSON or on an explicit list; no key-shaped string in any tracked `.md` | `tests/unit/test_publish_root.py` | live (ablated red) |

## Open lessons

One line each; full text: `memory/archive/gotcha-log-archive.md` § Archived 2026-12-19.

| When | Do | Seen |
|------|----|------|
| Deciding something a peer session may be building, or hearing a relayed decision | `ListAgents`, ask the owner; tell all affected sessions at once. A relayed "stop" is safe to follow, but let Jeroen confirm | 12-08, 12-16 |
| Moving a job | List what the old home opened, closed or deployed, and who reads each, before switching. Still true: `span-shortfall` issues are opened and closed only by `collect-data.yml` | 12-11 |
| Writing down a cause | Only the measurement that rules out the rivals makes it a fact; until then it is a hypothesis | 12-12, 12-14 |
| Running a repair over the archive | Dry-run; compare the touched set with the suspect set; sample by field; run a reviewer's counterexample on real data | 12-13 |
| Waiting on a process | `ps -eo pid,args \| grep "[p]attern"` or the PID; `pgrep -f` matches its own shell | 12-13 |
| Messaging a session that is not in `ListAgents` | Never `--resume` it; open an issue in its repo | 12-13 |
| Cloning this repo afresh | Copy `.git/info/exclude` (`local/`) and `.git/config`: the collector's clone carries `core.fsync=all` and a marker file | 12-16, 12-31 |
| Backing up or mirroring a repo whose history was cleaned | `--mirror`, old clones and old PR refs bring the removed history back. Bundle `main` only, and look at stale branches first | 12-31 |
| Writing a tool that destroys its input | Make it refuse the backup by name of what a backup looks like, and make `verify` fail on a run that did nothing | 12-31 |
| Probing a slow API from a script | Print each answer as it arrives (`flush=True`) and time one request first: a killed run lost 50 buffered results | 12-31 |
| Writing a script for a systemd unit | Test it under systemd (`systemd-run --user --wait`, fake mailer): no `/dev/stderr` by path; with `Restart=on-failure` a wrong exit code repeats the mail | 12-19 |
| Retrying a run because of one feed | Ask what the retry costs the other feeds (quota, good data overwritten) | 12-19 |
| Catching a sub-request's error to keep the rest | Returning normally switches off the base class retry: retry the lost part yourself (`_retry_single` or `_retry_with_backoff`), and treat a 200 without rows as lost | 12-23 |
| A quality warning fires on one series | Compare all types and zones for the same rows, and the slots around it: below-threshold neighbours hide the rest | 12-23 |
| Leaving rows out of a feed as "missing" | Ask what happens when that empties a member or drops its last row with some field: the drift gate can block every feed. Keep it as served, with a warning. The first fix covered only the empty member | 12-25 |
| Loosening or tightening a gate | Replay several bad days in a row, not one: a blocked run never advances the baseline, so taking a feed off the self-healing list blocks every feed daily. And let no two changed members vouch for each other | 12-27 |
| Reading a paged API | Compare rows received with the total it reports: NED returns at most 200 rows whatever `itemsPerPage` asks | 12-28 |
| Closing an issue on a script's result | Show its stderr, read back what it wrote, take hashes from `git log`: #110 was closed on a run that had written nothing | 12-28 |
| Filtering an upstream API by a parameter | Check that the rows returned obey it: ENTSOG ignores `operatorCountry`, so `gas_flows` summed all of Europe | 12-28 |
| Changing a published format | Search every repo for the host name and for hand-made decryption, not only the consumers you know: the #9 plan missed a third reader (FyE `core`) that would have failed | 12-29 |
| Testing what was just merged with `gh pr merge` | `git fetch` first and print the commit under test: `origin/main` was still the old code | 12-29 |
