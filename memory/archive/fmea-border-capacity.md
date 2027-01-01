# FMEA of the border capacity feed (#112)

Written before building (2026-12-31), built 2027-01-01 in `collectors/entsoe_capacity.py`; the tests carry the row numbers. Scores and rows as in `memory/fmea.md`. Added in review: a held slot keeps its evening answers, a short outage is waited out once, `late_start` for a series that starts late.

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

