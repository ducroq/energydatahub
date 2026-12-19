# Hypothesis Log

<!-- Beliefs this project acts on that are NOT yet established fact: position,
     counter-position, the method that would settle it, and a review date or trigger.
     Not for settled decisions (-> project_active_decisions.md), solved problems
     (-> gotcha-log.md) or work plans (-> work-items/).
     Write the entry WHEN the claim is made, not at end of session.
     /curate surfaces overdue entries; resolving them is the engineer's call.
     RETIRE: resolved or dormant entries move to `memory/archive/hypothesis-log-resolved.md`;
     a dormant one leaves a one-line pointer below with its reopen trigger. -->

## Open

### H13 — Collecting on sadalsuud publishes every slot, complete, before Augur needs it (2026-12-11)
**Position**: the 19:30 timer plus hourly retries ends both the missed and the late publishes (#50). **Counter**: one host, no fallback; a drift block ends the slot; a short entsoe waits until 04:30.
**Method**: for 30 slots, from `git log -- data/data_quality_report.json`: slot date, commit time, entsoe points. Count slots not complete by 05:00Z, when Augur stops waiting. Above ~1 in 10 is a defect: find the cause, do not just re-run. Do not add a GitHub fallback (Jeroen, 12-11) or a gate relent (`memory/archive/project_session_2026_09_04.md`).
**Review by**: 2027-01-11.

### H10 — Open-Meteo 429 storms came from GitHub's shared runner IPs (#58)
**Position**: they stop on sadalsuud's own IP. The move is the test. **Counter**: our own concurrency causes them, or others in the house share the IP.
**Method**: count `rate-limited (retry` lines per slot in sadalsuud's private `collect.log` (counts only, never paste lines: it holds keys). GitHub baseline: 9 of 22 runs, 10-06 to 10-27. None or almost none over 30 slots: position holds, and `OPENMETEO_API_KEY` is not needed; as many as before: revisit concurrency (the cap rule in `memory/project_active_decisions.md`).
**Review by**: 2027-01-11.

### H14 — NL's A75 never arrives as Consumption only (#103) (2026-12-12)
**Position**: both series always come together, so `_actual_generation_column` plus `actual_aggregated_missing` close the Consumption-as-generation class. **Counter**: a Consumption-only response drops its second column level in entsoe-py and reads as plain 'Fossil Gas', published as generation with no warning.
**Method**: over 30 slots, count `actual_aggregated_missing` in the quality reports and any slot where published NL gas averages under 1000 MW (ENTSO-E's Aggregated NL gas was above that on every day checked 2026-12-12). A low-gas slot with no warning is the counter case: compare that day against ENTSO-E's Aggregated.
**Tally**: 2/30 clean (12-12: neither issue `actual_aggregated_missing`, NL gas 985-8283 MW; 12-13: same, 1918-7985 MW, mean 5935).
**Review by**: 2027-01-11.

### H15 — `flatline` at 0.5 does not false-alarm on the listed series (2026-12-12)
**Position**: replayed over 60 slots, no price, load or DE wind series came near 0.5 (largest 0.10). **Counter**: a calm week, a nuclear outage or a holiday puts a real series at half zero or frozen.
**Method**: every `flatline:*` key in the next 30 reports gets a cause: real defect, or real data. One real-data hit on a listed series: drop it from `NEVER_FLAT_SERIES` or raise its threshold, saying why.
**Tally**: 1/30. 12-12 `flatline:balance_delta`: real defect: the report's `balance_delta_synthesised` issue says the balance_delta endpoint returned 429 (quota spent probing) and values defaulted to 0.0. 2/30. 12-13 `flatline:balance_delta`: real defect: `balance_delta_partial`, 2 of 6 windows, then a 429 (H17).
**Review by**: 2027-01-11.

### H16 — The 11 onshore-only series left as published are early Aggregated readings, not Consumption (#103) (2026-12-13)
**Position**: the series vote flagged them but they sit outside the known-bug files, and NL onshore Aggregated is revised up heavily for months (03-27: 79/96 cells nearer Consumption, none near it). **Counter**: they are Consumption (05-31: published 7-14 MW, Consumption 7-8, Aggregated 130-135), and Augur trains on them.
**Method**: compare each against NED's independent NL onshore-wind actual (`ned_production`, same day). Published near NED: position holds. Published far below NED and near ENTSO-E Consumption: repair those files with the series rule and tell Augur on augur#51. Files listed there.
**Review by**: 2027-01-11.
### H17 — TenneT's 12-13 429 was a burst limit, not the day quota (2026-12-14)
**Position**: 4 calls in 1.3 s; the 4th got a 429 67 ms after the 3rd, with 6 left per the last `X-RateLimit-Remaining-Day` seen. **Counter**: 8 - 3 = 5, so that 6 lags or the quota is not 8; the 429 may be the day quota after all, and the 12-14 retry would only add calls.
**Method**: read `balance_delta_partial.details.rate_limit_headers` (the 429's own headers) and `burst_retries` in the next runs' quality reports; a `complete` status after a burst retry settles it for burst.
**Evidence 2026-12-19**: holds; ready to resolve (engineer's call). 12-16, 12-17, 12-18 and 12-19: one 429 right after a fast call, the same window accepted ~30 s later, the day complete. Also measured from the 12-18/19 retries: the quota is 8 a day for balance-delta ALONE (settlement kept returning 200 after it was spent); a refused burst call counts (6 + 1 + 1 = 8 on both days); it resets at 00:00 UTC (spent at 23:30Z, full at 00:30Z; the 429's `Retry-After` points there too).
**Review by**: 2026-12-21.

## Dormant (full entries in `memory/archive/hypothesis-log-resolved.md`)

- **H6** — `MEMBER_MAPPED_FEEDS` + member homogeneity suffices for member drift (#44). **Reopens when a new per-location feed is added.**
- **H8** — merging all timestamp-map records ends the sampled-record false-positive class. **Reopens when #49 is built.**
- **H7** — the diagnostic-key exemption applies across the tripwire (#45). Mechanism live (60/60 window records blind, 2026-12-08), never exercised: no `grid_imbalance` wobble in the window. **Reopens on the next `grid_imbalance` diagnostic-key flip.**

Dated reviews behind H7 and H10: `memory/archive/hypothesis-history-2026-10-28.md`.

## Resolved

Resolved entries (H1, H2, H3, H4, H5, H9, H11, H12) live in `memory/archive/hypothesis-log-resolved.md`. Move an entry there when you resolve it.
