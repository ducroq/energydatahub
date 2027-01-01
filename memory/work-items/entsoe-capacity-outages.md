# Border capacity and plant outages from ENTSO-E (#112)

**What & why**: two nightly feeds for Augur. Scope, zones and request details: the issue. Neither blocks a publish (Jeroen, 2026-12-31).

## Status

- **Capacity: built 2027-01-01**, first nightly run slot 01-01. FMEA: `memory/archive/fmea-border-capacity.md`. Left to do: H20, due 2027-01-15.
- **Outages: not started.**

## Next action: outages (`A80`)

1. NL, BE, DE_LU, DK_1, NO_2, GB. Look first at `scripts/fetch_entsoe_outages.py` in augur (pages, 599 retries). Nights missed until then can be repaired by `mRID`.
2. Then FR, AT, CH, PL, CZ, SE_4, DK_2, `A78` and `A79`, once checked that they return data.

Copy from `collectors/entsoe_capacity.py`: runs after the prices, a time budget that holds at exit, one wait for the host breaker. Publish wiring: `memory/project_published_dataset_checklist.md`.

## FMEA for outages

Scores as in `memory/fmea.md`; O is a guess until the feed has run, D is L: nothing is built. Row = the row there.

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

- Every row has a check or a test, and each went red on a planted fault.
- False alarms measured first, on the past year Augur fetched.
- `scripts/measure_check_coverage.py` shows the new series as covered; the rows in `memory/fmea.md` are re-scored.

## Open question

What DE_LU and BE capacity means: before or after the auction (Augur checks it). Told Augur: from 2026-01-02 to 02-18 ENTSO-E served a constant there, not usable for training.

## Outcome

(open)
