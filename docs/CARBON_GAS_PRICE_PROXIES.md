# Carbon and gas price proxies

EU carbon (EUA) and Dutch gas (TTF) prices cost money at the exchanges. `market_proxies.json` carries free
daily closing prices that follow them; `market_history.json` keeps the last 180 days of TTF and carbon.
Code: `collectors/market_proxies.py`.

| Key | Ticker | Instrument | Unit | Source |
|-----|--------|-----------|------|--------|
| `carbon` | `CO2.L` | SparkChange Physical Carbon EUA ETC, London | EUR per share, follows EUR/tonne EUA | yfinance |
| `gas_ttf` | `TTF=F` | Dutch TTF gas future | EUR/MWh | yfinance |
| `gas` | `UNG` | United States Natural Gas Fund | USD per share | Alpha Vantage, then yfinance |

Use `gas_ttf` for European gas. `gas` is a US fund, kept for comparison.

## Rules

- **One key, one instrument.** If a source fails, the same ticker is tried elsewhere or the key is absent.
  Another fund never steps in: its price level differs, which reads as a market move.
- **No stale prices.** A quote more than 7 days old is not published (warning `stale_price`).
- `date` is the trading day of the price, not of the collection. Weekends and holidays have none.

## Files from before 2026-12-28

Not corrected; check `ticker` and `date` before using them.

- **`carbon` is unusable from 2026-03-20 on.** It was `KEUA` in USD, frozen at 22.82 of 2026-03-20 on most
  nights; on others it was `KRBN`, a global carbon fund, at 32 to 36.
- **`gas` was sometimes another fund**: `BOIL` (leveraged) in 13 files and `FCG` (gas companies) in 17,
  under the name of `UNG`.
- **`market_history` `carbon_eua`** held both; the first run after the change refills it with `CO2.L`.

## Using them in a model

- Gas and CO2 costs set the electricity price when a gas plant is marginal: roughly gas price / efficiency,
  plus about 0.4 t CO2/MWh times the carbon price.
- Use only prices known when the forecast is made: `price_lag1`, `price_lag2`, `price_lag7`, `mean_7d`,
  `mean_30d`, `volatility_7d`, `trend_7d` and `history` count trading days, not calendar days.
