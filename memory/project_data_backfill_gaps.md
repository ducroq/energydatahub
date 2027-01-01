---
name: Data backfill capabilities
description: Which collectors can backfill historical data vs which lose data permanently if not collected daily
type: project
---

Analyzed all collectors for backfill capability (2026-03-30):

**Can backfill** (historical API support): ENTSO-E family (not `border_capacity`), Elspot/Nord Pool, ENTSOG gas flows, GIE gas storage, NED production, TenneT imbalance, Luchtmeetnet, EnergyZero prices (measured 2026-12-23: the API returned 2026-11-23 and 2026-06-06)

**Lost with our tooling**: Weather forecasts (Open-Meteo solar/wind/demand). Open-Meteo's previous-runs API did return the 2026-11-23 forecast (checked 2026-12-23); whether it rebuilds the exact published vintage is untested

**Lost for good**: `ned_forecast_extended` (collected from 2026-12). NED's API showed one value per hour, rewritten until about delivery (measured 2026-12-28 on 11-28 and 11-29), so a backfill gives near-nowcasts, not the forecast as issued. `border_capacity` (from 2027-01): ENTSO-E still serves the values, but no publish time, so not what was known that evening

**Partially recoverable**: Market proxies (daily close via yfinance), EPEX (7-30 days history)

**Why:** Needed during March 2026 Actions outage. Our collectors fetch weather forecasts forward only, so a missed one is not recovered by our scripts.

**How to apply:** If collection is down, prioritize getting a run through to preserve weather forecasts, `ned_forecast_extended` and `border_capacity`. Other ENTSO-E feeds, Elspot, EnergyZero and grid data can always be backfilled later.

## Pre-Oct-2025 files

26 files (2025-09-28 to 10-24) have malformed timestamps in their non-ENTSO-E datasets, so `save_data_file()` rejects re-saving them. Jeroen: skip (2026-03-28). To fix one, normalize its timestamps first.

**No tool repairs prices in an existing `energy_price_forecast` file**: `backfill_missed_run.py` excludes prices, and `backfill_entsoe.py` (broken since schema 2.2, #57) was deleted 2026-12-25. ENTSO-E still serves the history.
