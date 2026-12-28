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
**Tally**: 17/30 (12-11 → 12-27): 14 complete by 19:37 Dutch time; 12-18 and 12-19 short (96 points, one ENTSO-E gap); 12-26 blocked by the drift gate, published by hand 12-27 08:27. That is 3 of 17 late or short, over the 1 in 10 line: two causes, both ENTSO-E data gaps, not the host. The drift cause is handled since 12-27 (`PER_FIELD_DRIFT_FEEDS`), and slot 12-27 proved it: DE_LU came without `solar_actual`, the slot published at 19:33 with a warning.
**Review by**: 2027-01-11.

### H10 — Open-Meteo 429 storms came from GitHub's shared runner IPs (#58)
**Position**: they stop on sadalsuud's own IP. The move is the test. **Counter**: our own concurrency causes them, or others in the house share the IP.
**Method**: count `rate-limited (retry` lines per slot in sadalsuud's private `collect.log` (counts only, never paste lines: it holds keys). GitHub baseline: 9 of 22 runs, 10-06 to 10-27. None or almost none over 30 slots: position holds, and `OPENMETEO_API_KEY` is not needed; as many as before: revisit concurrency (the cap rule in `memory/project_active_decisions.md`).
**Tally**: 17/30 (→ 12-27): no storm. But most runs get 1-2 "Too many concurrent requests" at the start, absorbed by one ~5 s retry: our own concurrency, harmless so far. Both positions hold in part.
**Review by**: 2027-01-11.

### H14 — NL's A75 never arrives as Consumption only (#103) (2026-12-12)
**Position**: both series always come together, so `_actual_generation_column` plus `actual_aggregated_missing` close the Consumption-as-generation class. **Counter**: a Consumption-only response drops its second column level in entsoe-py and reads as plain 'Fossil Gas', published as generation with no warning.
**Method**: over 30 slots, count `actual_aggregated_missing` in the quality reports and any slot where published NL gas averages under 1000 MW (ENTSO-E's Aggregated NL gas was above that on every day checked 2026-12-12). A low-gas slot with no warning is the counter case: compare that day against ENTSO-E's Aggregated.
**Tally**: 16/30 clean (12-12 → 12-27): no `actual_aggregated_missing`; daily mean NL gas 1129-8187 MW, except 747 in slot 12-20 (ENTSO-E zeros, #107) and 815 in slot 12-27: real, equal to ENTSO-E's Aggregated for 12-26 (815; Consumption 123).
**Review by**: 2027-01-11.

### H15 — `flatline` at 0.5 does not false-alarm on the listed series (2026-12-12)
**Position**: replayed over 60 slots, no price, load or DE wind series came near 0.5 (largest 0.10). **Counter**: a calm week, a nuclear outage or a holiday puts a real series at half zero or frozen.
**Method**: every `flatline:*` key in the next 30 reports gets a cause: real defect, or real data. One real-data hit on a listed series: drop it from `NEVER_FLAT_SERIES` or raise its threshold, saying why.
**Tally**: 16/30 (→ 12-27), 7 hits, all real defects: `balance_delta` 5 (12-12, 12-18, 12-20 quota; 12-13 partial day; 12-23 quota spent by a local test run), NL wind on- and offshore 12-20 (ENTSO-E zeros, #107). No false alarm, but one MISS: slot 12-19 had 41% zeros, under the 0.5 threshold; `all_types_zero` covers that case since 12-25 (#107).
**Review by**: 2027-01-11.

### H16 — The 11 onshore-only series left as published are early Aggregated readings, not Consumption (#103) (2026-12-13)
**Position**: the series vote flagged them but they sit outside the known-bug files, and NL onshore Aggregated is revised up heavily for months (03-27: 79/96 cells nearer Consumption, none near it). **Counter**: they are Consumption (05-31: published 7-14 MW, Consumption 7-8, Aggregated 130-135), and Augur trains on them.
**Method**: compare each against NED's independent NL onshore-wind actual (`ned_production`, same day). Published near NED: position holds. Published far below NED and near ENTSO-E Consumption: repair those files with the series rule and tell Augur on augur#51. Files listed there.
**Review by**: 2027-01-11.

### H18 — The checks added on 12-28 do not false-alarm (2026-12-28)
**Position**: `stuck_series` and `repeated_day` fired 0 times on 330 past runs; NO2 and the 5,000 GWh gas limit 0 times on 458. **Counter**: the limits were set on those same runs; `gas_balance` (25%), `stale_price` (7 days) and `border_completeness` meet holidays and calm weeks live for the first time. Dutch gas exit exceeded entry by 5-13% from April to September 2026, cause unknown.
**Method**: for 30 slots, give every `stuck_series`, `repeated_day`, `series_gaps`, `value_range`, `gas_balance`, `stale_price`, `series_completeness` and `border_completeness` in the quality reports a cause. One hit on real data: exempt that field or raise the limit, saying why.
**Tally**: 0/30 (first slot 12-28 evening).
**Review by**: 2027-01-27.

## Dormant (full entries in `memory/archive/hypothesis-log-resolved.md`)

- **H6** — `MEMBER_MAPPED_FEEDS` + member homogeneity suffices for member drift (#44). **Reopens when a new per-location feed is added.** Fired 2026-12-28 (`ned_forecast_extended`, registered at once, with a test over the publishable series sets); stays dormant.
- **H8** — merging all timestamp-map records ends the sampled-record false-positive class. **Reopens when #49 is built.**
- **H7** — the diagnostic-key exemption applies across the tripwire (#45). Mechanism live (60/60 window records blind, 2026-12-08), never exercised: no `grid_imbalance` wobble in the window. **Reopens on the next `grid_imbalance` diagnostic-key flip.**

Dated reviews behind H7 and H10: `memory/archive/hypothesis-history-2026-10-28.md`.

## Resolved

Resolved entries (H1-H5, H9, H11, H12, H17) live in `memory/archive/hypothesis-log-resolved.md`. Move an entry there when you resolve it.
