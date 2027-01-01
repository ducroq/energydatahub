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
