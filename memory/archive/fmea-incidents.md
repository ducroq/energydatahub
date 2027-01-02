# FMEA incidents, full text

Moved verbatim from `memory/fmea.md` on 2026-12-19, 12-23, 12-25 and 12-27. Row numbers refer to its table.

## Incident log (latest first)

| Date | Row | What | Fix |
|---|---|---|---|
| 2027-01-01 | 11 | ENTSO-E had no DE_LU load forecast: the drift gate blocked every feed, slot 01-01 published at 20:03 after a fix | `74d42050` for DE_LU; then the general rule of 2027-01-02, a gap publishes (`utils/known_shapes.py`) |
| 2026-12-26 | 11 | ENTSO-E left out DE_LU solar for one run: the drift gate blocked all 20 feeds, slot 12-26 published by hand at 08:27 | `d68f66da` warns when another zone carries the field; `df9c1201` mails each different loss |
| 2026-12-20 | 1 | ENTSO-E zeros for all NL generation types, 12-18 14:15 to 12-19 13:30, published as real; also one row each on 12-08 07:15 and 10-25 02:00 | `all_types_zero` in `collectors/entsoe_generation.py`; 95 rows in 3 files repaired 12-25 (`scripts/repair_genmix_nl.py --zero-rows`). ENTSO-E has no replacement for the 10-25 row, still 0 in the archive (#107) |
| 2026-12-23 | 3 | A local test run spent TenneT's day quota around 10:00 UTC: slot 12-23 carries 96 of 96 zero balance_delta | `scripts/run_tests.sh`; manual tests need `EDH_LIVE_TESTS=1` |
| 2026-12-19 | 13 | The 06:15 watcher mailed every 15 minutes for 11 hours | `ffbd3e7e`; test runs it on a socket |
| 2026-12-19 | 3, 1 | Retries of a held slot spent TenneT's quota: slot 12-18 published balance_delta zeros | `b379b785` keeps the complete day |
| 2026-12-19 | 5 | ENTSO-E has no NL prices for delivery day 12-19: slots 12-18 and 12-19 short (96 points) | Held, then published short, as designed; #34 gives elspot D+1 |
| 2026-12-12 | 1, 6 | Flatline replay: NL onshore wind actuals (`generation_mix`) at least half zero on 23 of 60 days. Cause: NL's A75 carries ('X', 'Actual Consumption') beside ('X', 'Actual Aggregated'), and ENTSO-E's response lists them in an order that changed between queries (Consumption first for 12-09 and 10-11, Aggregated first for 12-11); the collector took the first name match, so on those days it published Consumption as generation (the 23 flatline days are inferred, not each checked) (12-10 equalled Consumption to 0.00 MW in every field; gas 56 vs 3389 MW). DE_LU and BE carry no Consumption. An earlier entry blamed upstream placeholders: wrong | `_actual_generation_column` takes Aggregated only, `actual_aggregated_missing` warns when only Consumption came; `scripts/repair_genmix_nl.py` replaces each archived NL cell that equals Consumption; `flatline` (row 6 D L to M) |
| 2026-12-12 | 1, 14 | balance_delta zeros for 165 reports; the reason hid HTTP 422 "Period out of bounds" | `22718dde` 4-hour windows; `8f7a2ca3` persistent issues + error detail |
