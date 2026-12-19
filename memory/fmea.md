# FMEA: how the published data can go wrong

Living table, owner Jeroen. Created 2026-12-12 from a three-part review (practice, FMEA
literature, an audit of this pipeline); `utils/data_quality.py` and the README called the
checks "FMEA-based" before any such table existed.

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
| 1 | Fallback or synthesised values published as real (TenneT balance_delta zeros on 165 daily reports, 2026-06-08..12-11, counted from git history; ENTSO-E NL onshore wind actuals at least half zero on 23 of 60 days to 12-11, entirely zero on 9) | M | H | M | Collector issue + persistent-issue mail; balance coverage denominator; `flatline` check on `NEVER_FLAT_SERIES` | NL Consumption fixed 12-12 (incident log); the TenneT part keeps the scores. Open: archive repair + Augur (#103); hydro_run_of_river / hydro_reservoir and the FR nuclear forecast never published (#104) |
| 2 | Upstream rejects the request: 4xx for window, auth, retired endpoint | H | M | M | `collector_errors` (status + body); `:missing` streak; collector issues | |
| 3 | Daily quota or rate limit exhausted (TenneT 8 calls/day; Open-Meteo shared IP) | M | M | M | TenneT `quota_remaining_day` in details; Open-Meteo 429 budget | TenneT reset measured 12-19: 00:00 UTC; complete day reused by retries |
| 4 | Critical price feed missing (ENTSO-E outage) | H | M | H | Blocks; upstream-empty grace escalates after 3 runs | |
| 5 | Short day or span: feed carries fewer days than usual | H | M | H | ENTSO-E 184-point hold; span check mails | |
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
| 17 | Missing flow direction read as 0 MW (`entsoe_flows.py` `.get(..., 0.0)`) | M | L | L | None | Ranked check 5: mark missing instead of 0 |
| 18 | Known degradation never revisited ("known degraded" for months) | M | H | L | Persistent-issue mail fires once per change of the persistent key set | Ranked check 5: entries get an end date |

## Checks to build, ranked by this table

1. ~~Flatline and zero-share~~ built 2026-12-12 as an explicit list, not against each series' own history: balance_delta was zero on every slot of the 60-day window, so a history baseline would have learned the defect (`utils/data_quality.py` `NEVER_FLAT_SERIES`).
2. ~~Cross-source day-ahead price agreement~~ built 2026-12-13 for ENTSO-E vs Elspot, tolerance 0.5 EUR/MWh: replayed over 117 slots they never differed. EnergyZero is retail incl. VAT; EPEX comes from api.awattar.at (Austria), though its metadata says NL.
3. **Points per local day**: 92/96/100 on DST days (row 9). S H, D L, cheap.
4. **Step and level-shift checks against a trailing window** (rows 7, 8). Needs a history store; check 1 was built without one.
5. **Known degradations expire** (row 18) and **flows mark missing, not 0** (row 17).
6. **Revision diff on the overlap window** (row 12). Ranks above rows 7 and 17 by the rule, but is the largest build; after 1-5.

Every new check lands as warn + persistent-issue mail, never as a second blocking gate (CLAUDE.md).

## Incident log (latest first)

| Date | Row | What | Fix |
|---|---|---|---|
| 2026-12-12 | 1, 6 | Flatline replay: NL onshore wind actuals (`generation_mix`) at least half zero on 23 of 60 days. Cause: NL's A75 carries ('X', 'Actual Consumption') beside ('X', 'Actual Aggregated'), and ENTSO-E's response lists them in an order that changed between queries (Consumption first for 12-09 and 10-11, Aggregated first for 12-11); the collector took the first name match, so on those days it published Consumption as generation (the 23 flatline days are inferred, not each checked) (12-10 equalled Consumption to 0.00 MW in every field; gas 56 vs 3389 MW). DE_LU and BE carry no Consumption. An earlier entry blamed upstream placeholders: wrong | `_actual_generation_column` takes Aggregated only, `actual_aggregated_missing` warns when only Consumption came; `scripts/repair_genmix_nl.py` replaces each archived NL cell that equals Consumption; `flatline` (row 6 D L to M) |
| 2026-12-12 | 1, 14 | balance_delta zeros for 165 reports; the reason hid HTTP 422 "Period out of bounds" | `22718dde` 4-hour windows; `8f7a2ca3` persistent issues + error detail |
