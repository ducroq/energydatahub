# Read surface before the 2027-01-01 pruning (verbatim)

Three files as they were; the thinned versions are in their usual place.


<!-- ===== memory/project_active_decisions.md ===== -->

---
name: active-decisions
description: Standing architectural decisions and promoted patterns (moved out of MEMORY.md 2026-10-05)
metadata:
  type: project
---

# Active decisions

Read before changing severities, adding a collector against a shared host, adding a registry entry, or building/loosening a guard. Rule + pointer only; the incidents and measurements behind each are verbatim in `memory/archive/project_active_decisions-2026-12-08.md`.

## Data and storage

- Time resolution: store each source at native resolution, defer alignment to consumers — see [ADR-001](../docs/decisions/ADR-001-time-resolution-strategy.md)
- **#79 field drift may downgrade `load_forecast` (critical), for `load_actual`/`forecast_error` only** (2026-12-08, Jeroen). Augur reads only NL's `load_forecast` field (grep of augur `ml/`, 2026-12-08). Any other critical feed or field still enforces: `FIELD_DRIFT_CRITICAL_EXCEPTIONS` in `scripts/detect_schema_drift.py`. Recheck Augur before adding an entry.
- **`generation_mix` field drift warns when another zone still carries the lost field** (2026-12-27, Jeroen); lost everywhere, or carried by one zone only, it blocks once. The feed stays eligible for derived volatility, or such a break would block all feeds on every run. Why and until when: the comment at `PER_FIELD_DRIFT_FEEDS`, `scripts/detect_schema_drift.py`.
- **A missing NED series warns, never blocks** (2026-12-28, Jeroen): `NESTED_SERIES_FEEDS`. Accepted price: a whole class (`forecast` or `actual`) leaving all three types only warns too.
- **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them first.** With entsoe absent, Augur's consolidate falls back to elspot, then epex. Where elspot is missing too, the target is epex (Austrian, +16 EUR/MWh level bias, measured 2026-09-01); the fail-closed gate bounds that. A partial price feed would not save the vintage: `load_forecast` is entsoe-only and an Augur feature.
- **Publish what was DELIVERED, never what was configured.** Measure at `_validate_data` against the parsed data, not at `_fetch_raw_data`: a zone/location can fetch and still be dropped by the parser. Done for locations (`_openmeteo_shared.record_location_delivery`) and bidding zones (`_entsoe_shared.record_zone_delivery`). Borders too, since 2026-12-28 (#54).

## Rulings (Jeroen)

- **Critical list** (12-28): `weather_forecast_multi_location` is off `CRITICAL_FEEDS`; a graced feed never goes on it (#72, #46).
- **Closed as not needed** (12-28), do not rebuild without the reopen reason in the issue: #48, #56, #71, #2 (JAO), #21 (Liander). `load_forecast` and prices span today and tomorrow on purpose (#33).
- **Collection** (12-11): the GitHub schedule stays off, no fallback; no `publish-failure` issues (augur#49). A persistent-issue note in commit subjects is fine (12-12).
- **TenneT**: same key as sadalsuud; settlement 429 retry stays (12-12); one burst retry per run, then spaced windows; one extra call and up to ~12 min slower accepted (12-14). Retries of a short slot degrading TenneT: accepted 12-12. Retries reuse a complete day (`b379b785`, 12-19); a held slot's night retry can still spend the next slot's calls: left as is (#108, 12-31).
- **Prices**: `imbalance_price` bound +-15000 EUR/MWh (12-14); epex is labelled AT, entsoe_de DE_LU (12-13).
- **generation_mix**: hydro types kept (#104 closed); #103 repairs only known-bug files (12-13).
- **FMEA**: in `memory/`, scored H/M/L, owner Jeroen (12-12). A new feed gets its own before it is built (12-31).
- **The repo stays public** (12-31): reading and forking are fine; feeds stay encrypted, and any new file with real data must be too.
- **Old carbon prices** (from 2026-03-20) stay uncorrected in the archive; documented as unusable (12-28).

## Collectors on a shared host

- OpenMeteo `OPENMETEO_SEMAPHORE_CAP` = collector count (not lower): why is in the `collectors/_openmeteo_shared.py` docstring.
- **Multi-collector concurrent upstream pattern**: assume rate limits, CDN cooldowns, and "no data" 4xx that look transient. (1) shared semaphore cap ≥ collector count, (2) per-location retry with exponential backoff, (3) `raise_if_permanent` for 422/400/401/403/404 — any permanent exit from `_fetch_raw_data` MUST raise `NonRetryableError`, never plain `Exception`/`ValueError`, or the outer retry loop catches it, (4) pass `host_breaker_key`, and classify "answered fine, no rows" as non-host or a healthy source trips the breaker.

- GitHub Actions minutes are one 3,000/month budget for the whole account: check it before adding a workflow or schedule. Data-only pushes skip `test.yml` for that reason.

## Building and trusting guards

- **Parallel hard-coded registries**: two or more lists keyed on the same identifier (any language/format) → when adding the third item, collapse them OR add a test asserting they match. The publish lists have that test: `tests/unit/test_published_feed_registries.py`.
- **Warn-only bedding-in**: before flipping a guard to fail-mode, read the warnings it emitted, don't count green runs. Exercise introspection tools on real published payloads, not only fixtures.
- **A check reports its DENOMINATOR, not just its verdict**: "0 problems found" ≠ "0 problems findable". Emit `M of N judged` from the code, gate downstream consumers on a `checked` flag that is false when nothing was judged, and assert the denominator in tests. Shape: `utils/span_signature.py::evaluate_spans`, `scripts/report_span_shortfall.py`.
- **Silent quality-gate skip**: a registered behaviour can no-op at a downstream layer, and the absence looks like clean data. When wiring a new field/check/signal, **trace it end-to-end until you observe it on disk or in the operator log**; "registered = surfaced" is not evidence. When overriding a BaseCollector method, audit the whole contract (reset → fetch → parse → normalize → validate → metadata → inject → dataset).
- **Derive classifications from history, don't hand-maintain exception lists**: when adding the Nth entry to an allowlist for the same recurring class, ask whether membership can be computed from observed state (as `detect_schema_drift.py::derive_volatile_feeds()` does). **Limit**: a history-derived classifier learns only from observations that get *recorded* — check that the failing path still writes the evidence (H3), and that what the gate stops counting the classifier also stops counting.
- **Guard signal integrity — always-red is as corrosive as always-green**. Before shipping a guard, see it pass on known-good input AND fail on known-bad. Ablate (revert the predicate, delete the entry) and see red. A grep and a `<!-- verify -->` probe are guards too.
- **Reconstruct an opaque hash flip, don't infer it**: `scripts/explain_shape_hash.py <feed> <hash>` names lost fields. No match: re-fetch the same window upstream and compare shapes until the failing hash matches byte-exactly.
- **Testing concurrent retries**: a fake clock that sums `asyncio.sleep` is sound for one task only; for concurrent tasks scale real time down. Always run a regression test against the unfixed code first.

## Framework adoption declines (do not re-derive)

- Cheaper review tiers (v1.45.1, v1.50.0 `Reviewer model`): declined; the extra lenses caught blockers the tests missed (08-14, 09-10, 09-21). Revisit only with a measured comparison here.
- `tagfree` / tag-based steps in `release` (v1.21.0, v1.34.0 #94, v1.43.0, v1.48.0, v1.51.0, v1.53.0): not applicable — no git tags, and Augur holds no copy of an artifact.


<!-- ===== memory/gotcha-log.md ===== -->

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


<!-- ===== memory/work-items/entsoe-capacity-outages.md ===== -->

# Border capacity and plant outages from ENTSO-E (#112)

**What & why**: two feeds for Augur. Capacity (`A61`, `A01` and `A02`, five NL borders, both directions) first: a missed night is lost. Then outages (`A80`: NL, BE, DE_LU, DK_1, NO_2, GB; later FR, more zones, `A78`, `A79`). Border findings and request details: the issue.

**Decided (Jeroen, 2026-12-31)**: capacity, then outages in steps, then the step check. Quality checks are built in from the start, from the FMEA below. Neither feed blocks a publish.

## FMEA before building

Scores as in `memory/fmea.md`; O is a guess until the feed has run. Capacity is built (2027-01-01, `collectors/entsoe_capacity.py`; a test per row, each seen red on a planted fault). Outages are not, so D is L there. Row = the row there.

### Capacity

| # | Failure mode | Row | S | O | Built in from the start |
|---|---|---|---|---|---|
| C1 | A catch-up run at 08:30 stores values as if they were known the evening before | 19 | M | M | Store the fetch time per request; warn when it falls after the slot's evening |
| C2 | A missing value stored as 0 MW. Zero is a real value here (seen on DE_LU and BE) | 17 | M | M | Missing stays absent, never 0; delivered and missing directions listed; `partial_fetch_failed` |
| C3 | Repeated values are left out of the answer: read as gaps, or filled past the period | 1 | M | H | Fill only inside the answer's own period; test on a saved DK_1 answer (1 point, 2 days) |
| C4 | Tomorrow's values not there yet at 19:30 | 5 | M | M | Per direction: does it reach the end of D+1? `short_horizon` if not |
| C5 | Week-ahead stops before D+3, likely at weekends | 5 | M | H | Record the reach; warn when it stops before Sunday night. What is normal per weekday: review after 14 nights |
| C6 | Directions swapped | 1 | M | L | Test on a saved DE_LU answer, where the two directions differ |
| C7 | Hourly day-ahead and daily week-ahead values mixed | 8 | M | L | Separate sections, each with its resolution |
| C8 | Our requests (20, about 20 s each) slow or trip the shared ENTSO-E breaker and cost us the prices | 4 | H | M | Run after all other ENTSO-E feeds; few at once; a time budget; test that a failure here leaves the price feed intact |
| C9 | A cable's constant capacity (700 MW for days) mailed as stuck | 6 | L | H | Leave cables out of `stuck_series`, `repeated_day` and `flatline`, by name |
| C10 | Impossible value | 7 | M | L | Limits per border: never negative, upper bound from past data |

### Outages

| # | Failure mode | Row | S | O | Built in from the start |
|---|---|---|---|---|---|
| O1 | Only the first 200 reports read | 20 | M | H | Page until a short page; a full last page is an issue |
| O2 | A failed zone looks like "no outages" | 16 | M | M | Three states per zone: reports, none (ENTSO-E says so), failed |
| O3 | Cancelled or old versions counted as active | 1 | M | M | Keep status and version; one row per id, the highest version |
| O4 | Pages shift while we read: a report twice, or missed | 16 | M | L | Drop doubles by id and version; count them |
| O5 | Publish time missing, or later than our fetch | 19 | M | L | Warn and flag the report |
| O6 | Available MW above nominal, negative, or end before start | 7 | M | M | Check per report; flag it, don't drop it |
| O7 | Reports without a real end (one runs 2016-2050) stretch the feed | 5 | L | H | Keep as served; never expand to hourly rows; leave out of the span check |
| O8 | Most existing checks read time series, so a list of reports passes unseen, or trips the drift gate | 11 | M | H | Own checks: report count per zone against its recent median; a stable shape for the drift gate |

## Done when

- Every row has a check or a test, and each one went red on a planted fault.
- False alarms measured first: outages on the past year Augur fetched; capacity on past ENTSO-E answers. C1, C4 and C5 can only be judged on live nights: review after 14.
- `scripts/measure_check_coverage.py` shows the new series as covered; the rows in `memory/fmea.md` are re-scored.

## Open questions

- ENTSO-E served one constant value per direction for DE_LU and BE from 2026-01-02 to 02-18 (about 1080 and 618 MW): a placeholder? Not usable for training.
- What DE_LU and BE capacity means: before or after the auction (Augur checks it).
- What is there at 19:30.

## Outcome

(open)
