# FMEA: how the published data can go wrong

Living table, owner Jeroen. Created 2026-12-12 from a three-part review (practice, FMEA
literature, an audit of this pipeline).

**Keep it alive.** Every incident maps to a row: update it, or add one. Re-score after a fix,
saying why D changed. Review it at each `/audit-context` (the skill does not read it
itself); a warning still active past its escalation window is itself a finding.

## Scoring (High / Medium / Low)

- **S (severity)**: effect on Augur's forecast, not on the feed. H = wrong or missing training
  target or price input; M = a secondary feature or the dashboard; L = cosmetic.
- **O (occurrence)**: from incidents and report history, not guesses. H = monthly or more;
  M = a few times a year; L = rare or never seen.
- **D (detection)**: credit only for detection that leads to action. H = blocks the publish,
  or mails with a named response; M = recorded AND escalates (persistent-issue mail after
  3 slots); L = recorded only, or not at all. **A warning nobody acts on is D = L.**
- **Priority**: S first, then O, then D (AIAG-VDA order, without its 1-10 tables). Act on
  every row with S = H and D = L first. Rows with D >= M already have a working control and
  are not on the build list; among S = M rows, cost breaks ties.

## Failure modes

| # | Failure mode | S | O | D | Control now | Next |
|---|---|---|---|---|---|---|
| 1 | Fallback, synthesised or placeholder values published as real (TenneT balance_delta zeros; ENTSO-E NL generation zeros) | M | H | M | Collector issue + persistent-issue mail; balance coverage denominator; `flatline` check on `NEVER_FLAT_SERIES` | A row with every NL generation type at 0 is never real: warn, publish as missing (#107); `flatline` misses it under 50% |
| 2 | Upstream rejects the request: 4xx for window, auth, retired endpoint | H | M | M | `collector_errors` (status + body); `:missing` streak; collector issues | |
| 3 | Daily quota or rate limit exhausted (TenneT 8 calls/day; Open-Meteo shared IP) | M | M | M | TenneT `quota_remaining_day` in details; Open-Meteo 429 budget | A held slot's retry after 00:00 UTC still spends the next slot's calls (#108) |
| 4 | Critical price feed missing (ENTSO-E outage) | H | M | H | Blocks; upstream-empty grace escalates after 3 runs | |
| 5 | Short day or span: feed carries fewer days than usual | H | M | H | ENTSO-E 184-point hold; span check mails | Points per local day (elspot D and D+1 from slot 2026-12-23, #34, unverified; the span check expects 1 elspot day until ~90 runs later, a lost day files `partial_fetch_failed`) |
| 6 | Frozen or stale values: same value repeated, or an old cache | H | L | M | `flatline` check (registered series, within one run) + persistent-issue mail; run-time staleness; market-proxy cache expiry | Repeat-run (today's values = yesterday's) not covered |
| 7 | Implausible jump inside the valid range | M | L | L | Range check only (bounds, not steps) | Step / jump check |
| 8 | Unit or resolution change (MW vs MWh, 60 vs 15 min) | H | L | M | Shape signature (structure only: 96 and 192 records hash the same); span | Level-shift check vs trailing window |
| 9 | Timezone or DST misalignment (missing or doubled hour) | H | L | L | Unit tests; Amsterdam normalisation | Points-per-local-day check (92/96/100) |
| 10 | One price source wrong while the others are right | H | L | M | ENTSO-E vs Elspot agreement (`day_ahead_price_agreement`, warn + persistent mail; flags both, cannot say which is wrong) | A third independent NL source would name the wrong one, assuming one fault at a time |
| 11 | Schema or structure drift | H | M | H | Drift gate blocks (`scripts/detect_schema_drift.py`) | |
| 12 | Upstream revises data already published | M | M | L | None | Diff the overlap window between runs |
| 13 | Run never fires or never publishes | H | L | H | situla 06:15 watcher mails | |
| 14 | Logged reason hides the cause | M | H | M | HTTP status + scrubbed body in issues and `collector_errors` | Sample reasons at `/audit-context` |
| 15 | A secret reaches the public report or repo | H | L | L | Prevention, not detection: pattern scrub + redaction by secret value; push protection blocks a committed key (D = H on that path only) | `collect.log` holds keys: never share |
| 16 | Sub-request lost but feed published (NED per type, GIE/EnergyZero per day) | M | M | M | `partial_fetch_failed` issue + streak | |
| 17 | Missing flow direction read as 0 MW (`entsoe_flows.py` `.get(..., 0.0)`) | M | L | L | None | Ranked check 4: mark missing instead of 0 |
| 18 | Known degradation never revisited ("known degraded" for months) | M | H | L | Persistent-issue mail fires once per change of the persistent key set | Ranked check 4: entries get an end date |

## Checks to build, ranked by this table

1. Built: `flatline` (12-12, explicit list `NEVER_FLAT_SERIES`, because a history baseline had learned the defect) and `day_ahead_price_agreement` (12-13, ENTSO-E vs Elspot, 0.5 EUR/MWh; EnergyZero is retail incl. VAT, EPEX is Austrian).
2. **Points per local day**: 92/96/100 on DST days (row 9). S H, D L, cheap.
3. **Step and level-shift checks against a trailing window** (rows 7, 8). Needs a history store.
4. **Known degradations expire** (row 18) and **flows mark missing, not 0** (row 17).
5. **Revision diff on the overlap window** (row 12). Ranks above rows 7 and 17 by the rule, but is the largest build; after 2-4.

Every new check lands as warn + persistent-issue mail, never as a second blocking gate (CLAUDE.md).

## Incident log (latest first)

Full text of the 12-12 rows: `memory/archive/fmea-incidents.md`.

| Date | Row | What | Fix |
|---|---|---|---|
| 2026-12-20 | 1 | ENTSO-E zeros for all NL generation types, 12-18 14:15 to 12-19 13:30, published as real | Open: #107 |
| 2026-12-20 | 3 | Slot 12-19's night retry spent slot 12-20's TenneT calls: 16 of 96 balance_delta real | Open: #108 |
| 2026-12-19 | 13 | The 06:15 watcher mailed every 15 minutes for 11 hours | `ffbd3e7e`; test runs it on a socket |
| 2026-12-19 | 3, 1 | Retries of a held slot spent TenneT's quota: slot 12-18 published balance_delta zeros | `b379b785` keeps the complete day |
| 2026-12-19 | 5 | ENTSO-E has no NL prices for delivery day 12-19: slots 12-18 and 12-19 short (96 points) | Held, then published short, as designed; #34 gives elspot D+1 |
| 2026-12-12 | 1, 6 | NL `generation_mix` published Consumption as generation | Aggregated only; `actual_aggregated_missing` warns; `scripts/repair_genmix_nl.py`; `flatline` |
| 2026-12-12 | 1, 14 | balance_delta zeros on 165 reports; the logged reason hid HTTP 422 | `22718dde` 4-hour windows; `8f7a2ca3` persistent issues + error detail |
