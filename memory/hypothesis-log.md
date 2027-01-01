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
**Tally**: 21/30 (12-11 → 12-31): 18 complete by 19:37 Dutch time; 12-18 and 12-19 short, 12-26 blocked by the drift gate. That is 3 of 21, over the 1 in 10 line; all are ENTSO-E data gaps, not the host. The 12-26 cause is handled (`PER_FIELD_DRIFT_FEEDS`): the same gap on 12-27 published on time.
**Review by**: 2027-01-11.

### H10 — Open-Meteo 429 storms came from GitHub's shared runner IPs (#58)
**Position**: they stop on sadalsuud's own IP. The move is the test. **Counter**: our own concurrency causes them, or others in the house share the IP.
**Method**: count `rate-limited (retry` lines per slot in sadalsuud's private `collect.log` (counts only, never paste lines: it holds keys). GitHub baseline: 9 of 22 runs, 10-06 to 10-27. None or almost none over 30 slots: position holds, and `OPENMETEO_API_KEY` is not needed; as many as before: revisit concurrency (the cap rule in `memory/project_active_decisions.md`).
**Tally**: 20/30 (→ 12-30): no storm. Most runs get 1-2 "Too many concurrent requests" at the start, absorbed by one ~5 s retry: our own concurrency, harmless so far. Both positions hold in part.
**Review by**: 2027-01-11.

### H14 — NL's A75 never arrives as Consumption only (#103) (2026-12-12)
**Position**: both series always come together, so `_actual_generation_column` plus `actual_aggregated_missing` close the Consumption-as-generation class. **Counter**: a Consumption-only response drops its second column level in entsoe-py and reads as plain 'Fossil Gas', published as generation with no warning.
**Method**: over 30 slots, count `actual_aggregated_missing` in the quality reports and any slot where published NL gas averages under 1000 MW (ENTSO-E's Aggregated NL gas was above that on every day checked 2026-12-12). A low-gas slot with no warning is the counter case: compare that day against ENTSO-E's Aggregated.
**Tally**: 20/30 clean (12-12 → 12-31): no `actual_aggregated_missing`. Four slots under 1000 MW: 12-20 (747, ENTSO-E zeros, #107); 12-27 (815), 12-28 (797) and 12-29 (922) are real, equal to ENTSO-E's Aggregated (Consumption 106-150).
**Review by**: 2027-01-11.

### H15 — `flatline` at 0.5 does not false-alarm on the listed series (2026-12-12)
**Position**: replayed over 60 slots, no price, load or DE wind series came near 0.5 (largest 0.10). **Counter**: a calm week, a nuclear outage or a holiday puts a real series at half zero or frozen.
**Method**: every `flatline:*` key in the next 30 reports gets a cause: real defect, or real data. One real-data hit on a listed series: drop it from `NEVER_FLAT_SERIES` or raise its threshold, saying why.
**Tally**: 20/30 (→ 12-31), 7 hits, all real defects (`balance_delta` 5, NL wind 2), no false alarm. One miss: slot 12-19 had 41% zeros, under the threshold; `all_types_zero` covers that since 12-25 (#107).
**Review by**: 2027-01-11.

### H16 — The 11 onshore-only series left as published are early Aggregated readings, not Consumption (#103) (2026-12-13)
**Position**: the series vote flagged them but they sit outside the known-bug files, and NL onshore Aggregated is revised up heavily for months (03-27: 79/96 cells nearer Consumption, none near it). **Counter**: they are Consumption (05-31: published 7-14 MW, Consumption 7-8, Aggregated 130-135), and Augur trains on them.
**Method**: compare each against NED's independent NL onshore-wind actual (`ned_production`, same day). Published near NED: position holds. Published far below NED and near ENTSO-E Consumption: repair those files with the series rule and tell Augur on augur#51. Files listed there.
**Review by**: 2027-01-11.

### H18 — The checks added on 12-28 do not false-alarm (2026-12-28)
**Position**: `stuck_series` and `repeated_day` fired 0 times on 330 past runs; NO2 and the 5,000 GWh gas limit 0 times on 458. **Counter**: the limits were set on those same runs; `gas_balance` (25%), `stale_price` (7 days) and `border_completeness` meet holidays and calm weeks live for the first time. Dutch gas exit exceeded entry by 5-13% from April to September 2026, cause unknown.
**Method**: for 30 slots, give every `stuck_series`, `repeated_day`, `series_gaps`, `value_range`, `gas_balance`, `stale_price`, `series_completeness` and `border_completeness` in the quality reports a cause. One hit on real data: exempt that field or raise the limit, saying why.
**Tally**: 4/30 (→ 12-31): no hit.
**Review by**: 2027-01-27.

### H20 — The border capacity checks fit what ENTSO-E serves at 19:30 (#112) (2027-01-01)
**Position**: at 19:30 day-ahead covers D+1 and week-ahead the running week, so `short_horizon`, `late_start`, `late_fetch` and `stuck_series` stay silent on good nights. **Counter**: seen on one Thursday and one Friday only, around midday; DE_LU and BE stopped at Sunday night, so days 2 and 3 may be missing every weekend, and on a weekend the week-ahead check asks almost nothing.
**Method**: over 14 slots, list `reaches_until` per border and weekday from `metadata.requests`, and give each issue a cause. Then set the least reach per weekday, and tell Augur which days 2 and 3 never come.
**Review by**: 2027-01-15.

## Dormant (full entries in `memory/archive/hypothesis-log-resolved.md`)

- **H6** — member homogeneity suffices for member drift. Registration is a test since 12-29 (`tests/unit/test_member_registries.py`, #44 closed; its limits, such as `wind_forecast`, are in the docstring). **Reopens when a member dropout is misjudged, or to decide on `nordic_hydro`.**
- **H8** — merging all timestamp-map records ends the sampled-record false-positive class. **Reopens when #49 is built.**
- **H7** — the diagnostic-key exemption applies across the tripwire (#45). Mechanism live (60/60 window records blind, 2026-12-08), never exercised: no `grid_imbalance` wobble in the window. **Reopens on the next `grid_imbalance` diagnostic-key flip.**

Dated reviews behind H7 and H10: `memory/archive/hypothesis-history-2026-10-28.md`.

## Resolved

Resolved entries (H1-H5, H9, H11, H12, H17, H19) live in `memory/archive/hypothesis-log-resolved.md`. Move an entry there when you resolve it.
