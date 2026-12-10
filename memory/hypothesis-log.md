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

### H2 — Daily-run failures are transient upstream/runner faults, not defects
**Position**: failures are environmental. **Counter**: a failure rate called "transient" is how GoogleWeather 401'd for seven months.
**Method**: tabulate the last 30 scheduled runs by FAILING STEP (*Collect data*, *Assert data quality*, *Schema-drift tripwire*, runner). A non-infrastructure class above ~1 in 10 is a defect: open an issue, do not re-run.
**Standing conclusion**: the position does not hold. Every failure since 08-14 had a distinct, findable cause; the defect is that each all-or-nothing gate's only lever is withholding all 20 feeds. Remedy chosen 2026-09-04: detect, don't relent (#50 alerting, #53 span check). **Do not rebuild a relent** (measured and declined: `memory/archive/project_session_2026_09_04.md`).
**Last run**: 2026-12-10. 29 collecting runs (11-10 → 12-10): 2 failures (7%), both with known causes: `44197847187` (#79, shipped 12-08) and `44829093119` (Open-Meteo quota, H10). Every run since 11-20 published.
**Review by**: 2027-01-10, same Method.

## Dormant (full entries in `memory/archive/hypothesis-log-resolved.md`)

- **H6** — `MEMBER_MAPPED_FEEDS` + member homogeneity suffices for member drift (#44). **Reopens when a new per-location feed is added.**
- **H8** — merging all timestamp-map records ends the sampled-record false-positive class. **Reopens when #49 is built.**
- **H7** — the diagnostic-key exemption applies across the tripwire (#45). Mechanism live (60/60 window records blind, 2026-12-08), never exercised: no `grid_imbalance` wobble in the window. **Reopens on the next `grid_imbalance` diagnostic-key flip.**
- **H10** — Open-Meteo 429 storms are shared-runner-IP contention (#58). Favoured by the 11-20 daily-quota 429; keyed endpoint built (`1445bb88`), inert. **Reopens when `OPENMETEO_API_KEY` is set, or a storm blocks another publish.**

Dated reviews behind H2, H7 and H10: `memory/archive/hypothesis-history-2026-10-28.md`.

## Resolved

Resolved entries (H1, H3, H5, H9, H12) live in `memory/archive/hypothesis-log-resolved.md`. Move an entry there when you resolve it.
