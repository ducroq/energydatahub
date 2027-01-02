# FMEA: how the published data can go wrong

Living table, owner Jeroen. Every incident maps to a row: update it or add one, and re-score after a
fix, saying why D changed. Review at each `/audit-context` (the skill does not read this file).

**Scoring (H/M/L)**
- **S**: effect on Augur's forecast, not on the feed. H = wrong or missing training target or price input; M = a secondary feature or the dashboard; L = cosmetic.
- **O**: from incidents and report history. H = monthly or more; M = a few times a year; L = rare or never seen.
- **D**: credit only for detection that leads to action. H = blocks the publish, or mails with a named response; M = recorded AND escalates (persistent-issue mail after 3 slots); L = recorded only, or not at all. **A warning nobody acts on is D = L**, and one still active past its escalation window is itself a finding.
- **Priority**: S, then O, then D. S = H with D = L first; D >= M already has a working control and is not on the build list; among S = M, cost breaks ties.

## Failure modes

| # | Failure mode | S | O | D | Control now | Next |
|---|---|---|---|---|---|---|
| 1 | Fallback, synthesised or placeholder values published as real (TenneT balance_delta zeros; ENTSO-E NL generation zeros) | M | H | M | Collector issue + persistent-issue mail; balance coverage denominator; `flatline` check on `NEVER_FLAT_SERIES`; `all_types_zero` (generation_mix rows with every type at 0 left out, with a warning; published as served where dropping them would lose the zone or a field, which can trip the drift gate) | A single type at 0 while the others are real: `flatline` covers wind only, from 50% |
| 2 | Upstream rejects the request: 4xx for window, auth, retired endpoint | H | M | M | `collector_errors` (status + body); `:missing` streak; collector issues | |
| 3 | Daily quota or rate limit exhausted (TenneT 8 calls/day; Open-Meteo shared IP) | M | M | M | TenneT `quota_remaining_day` in details; Open-Meteo 429 budget | A held slot's retry after 00:00 UTC still spends the next slot's calls (#108: left as is, Jeroen 12-31) |
| 4 | Critical price feed missing (ENTSO-E outage) | H | M | H | Blocks; upstream-empty grace escalates after 3 runs | |
| 5 | Short day or span: feed carries fewer days than usual | H | M | H | ENTSO-E 184-point hold; span check mails (one day of slack for `nordic_hydro`, gas storage, gas_ttf) | `series_gaps` warns on 10% or more missing inside any series (12-28); a cut at the start or end is seen only as whole days. Elspot carries D and D+1 since slot 2026-12-23 (#34); the span check expects 1 elspot day until ~90 runs after 12-23; a lost day files `partial_fetch_failed` |
| 6 | Frozen or stale values: same value repeated, or an old cache | H | L | M | `flatline` (registered series); `stuck_series` and `repeated_day` (every feed, against the previous day's run, 12-28); `stale_price` rejects old quotes; run-time staleness | Daily and slower series |
| 7 | Implausible jump inside the valid range | M | L | L | Value limits on every feed since 12-28 (bounds, not steps) | Step / jump check |
| 8 | Unit or resolution change (MW vs MWh, 60 vs 15 min) | H | L | M | Shape signature (structure only: 96 and 192 records hash the same); span | Level-shift check vs trailing window |
| 9 | Timezone or DST misalignment (missing or doubled hour) | H | L | L | Unit tests; Amsterdam normalisation | A lost clock-change hour is 1-4% of a series, below the `series_gaps` threshold |
| 10 | One price source wrong while the others are right | H | L | M | ENTSO-E vs Elspot agreement (`day_ahead_price_agreement`, warn + persistent mail; flags both, cannot say which is wrong) | A third independent NL source would name the wrong one, assuming one fault at a time |
| 11 | Schema or structure drift; an upstream field gap looks the same | H | M | H | Drift gate blocks an addition or retype, or losing NL prices or load (`scripts/detect_schema_drift.py`); any other gap publishes and is mailed, weekly while it lasts | A field our own code drops by mistake is mailed, not blocked (accepted 2027-01-02) |
| 12 | Upstream revises data already published | M | M | L | None | Diff the overlap window between runs |
| 13 | Run never fires or never publishes | H | L | H | situla 06:15 watcher mails | |
| 14 | Logged reason hides the cause | M | H | M | HTTP status + scrubbed body in issues and `collector_errors` | Sample reasons at `/audit-context` |
| 15 | A secret reaches the public report or repo | H | L | L | Prevention, not detection: pattern scrub + redaction by secret value; push protection blocks a committed key (D = H on that path only) | `collect.log` holds keys: never share |
| 16 | Sub-request lost but feed published (NED per type, GIE/EnergyZero per day) | M | M | M | `partial_fetch_failed` issue + streak; `ned_forecast_extended` also `short_horizon`, and is absent below 3 of 4 series; a NED series answered with no rows files `series_completeness` (12-28) | Lost NED series warn, never block (`NESTED_SERIES_FEEDS`, 12-28) |
| 17 | Missing flow direction read as 0 MW (`entsoe_flows.py` `.get(..., 0.0)`) | M | L | M | `border_completeness` warns when a whole border is missing (D up 12-28); single hours are not seen | Ranked check 2: mark missing instead of 0 |
| 18 | Known degradation never revisited ("known degraded" for months) | M | H | L | Persistent-issue mail fires once per change of the persistent key set | Ranked check 2: entries get an end date |
| 19 | A value counted as known earlier than it was (late retry, no publish time at the source) | M | M | M | `border_capacity`: fetch time per request, `late_fetch` warns and is mailed after 3 slots; a slot held for late prices keeps its evening answers (`EDH_CAPACITY_CACHE`) | Outages feed, same work item: `memory/work-items/entsoe-capacity-outages.md` |
| 20 | A capped answer read as complete (ENTSO-E outages: 200 reports a page) | M | M | L | None; no current feed is known to hit a cap | Same work item |

## Checks to build, ranked by this table

1. **Step and level-shift checks against a trailing window** (rows 7, 8). Needs a history store.
2. **Known degradations expire** (row 18) and **flows mark missing, not 0** (row 17).
3. **Revision diff on the overlap window** (row 12). Ranks above rows 7 and 17 by the rule, but is the largest build; after 1-2.

Built: `flatline` (explicit list, because a history baseline had learned the defect), `day_ahead_price_agreement` (leaves out EnergyZero, retail incl. VAT, and EPEX, Austrian), `all_types_zero`, `series_gaps`, limits for every feed, `stuck_series` and `repeated_day` (12-28). Measure coverage before and after a change: `scripts/measure_check_coverage.py`.

Every new check lands as warn + persistent-issue mail, never as a second blocking gate (CLAUDE.md).

**A new feed gets its own FMEA before it is built** (Jeroen, 2026-12-31), its checks ship with it, and lasting rows move into this table.

## Incident log (latest first)

Open incidents only; closed ones: `memory/archive/fmea-incidents.md`.

| Date | Row | What | Fix |
|---|---|---|---|
| 2026-12-20 | 3 | Slot 12-19's night retry spent slot 12-20's TenneT calls: 16 of 96 balance_delta real | None: #108 closed, reopen if it recurs |
