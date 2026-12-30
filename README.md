# Energy Data Hub

Collects energy prices, weather, grid, gas and carbon data for electricity price prediction in the Netherlands,
and publishes it daily as encrypted JSON. What is collected, per feed: [docs/DATA_COLLECTION_OVERVIEW.md](docs/DATA_COLLECTION_OVERVIEW.md).

```
collectors/ (one per source, on BaseCollector: retry, circuit breaker)
    → timezone normalisation, schema registry, quality checks
    → AES-CBC + HMAC-SHA256 encryption
    → docs/ on main (raw.githubusercontent.com)
    → Augur (forecasts and dashboard)
```

The daily run is a systemd timer on sadalsuud at 19:30 Dutch time, retried through the night
(`scripts/run_collection.sh`). [docs/CI_CD_SETUP.md](docs/CI_CD_SETUP.md) covers it, the tests and the manual
emergency workflow.

## Reading the data

The feeds are listed in `scripts/published_feeds.txt`. The latest copy of each is at
`https://raw.githubusercontent.com/ducroq/energydatahub/main/docs/<feed>.json`; every past run is in `data/`.

A file is base64 of IV, ciphertext and HMAC-SHA256 signature, with two 256-bit keys. Verify the signature before
decrypting. The content is JSON, plain or gzipped: unzip when it starts with bytes `1f 8b`.
`utils/secure_data_handler.py` does all of this.

**Files written from slot 2026-12-30 on are gzipped**; older ones in `data/` are plain. Code that expects plain JSON fails on them, and a pipeline that skips
bad files or falls back to a cache can hide that. Update your reader, and check that your newest data is really new.

Each dataset has `metadata` (type, source, units, `schema_version`, start and end) and `data`.
Most feeds key `data` by source, location, zone or series first, then by timestamp in Europe/Amsterdam. Bring an
older file to the current schema with `migrate_to_current` in `utils/schema_registry.py`.

To read a file in Python, from the repository root with `secrets.ini` in place:

```python
import base64
from utils.helpers import load_config, load_data_file
from utils.secure_data_handler import SecureDataHandler

config = load_config('.')
keys = [base64.b64decode(config.get('security_keys', k)) for k in ('encryption', 'hmac')]
data = load_data_file('data/gas_flows.json', SecureDataHandler(*keys))
```

## Running it

Python 3.12 or later.

```bash
git clone https://github.com/ducroq/energydatahub.git && cd energydatahub
python3 -m venv venv && venv/bin/pip install -r requirements.txt
venv/bin/python data_fetcher.py      # needs secrets.ini
scripts/run_tests.sh                 # all tests, in parallel
```

`secrets.ini`, never committed:

```ini
[api_keys]
entsoe = YOUR_ENTSOE_API_KEY
tennet = YOUR_TENNET_API_KEY
# optional; without a key the feed is skipped
ned = YOUR_NED_API_KEY
alpha_vantage = YOUR_ALPHA_VANTAGE_API_KEY
gie = YOUR_GIE_API_KEY

[security_keys]
encryption = YOUR_BASE64_ENCODED_ENCRYPTION_KEY
hmac = YOUR_BASE64_ENCODED_HMAC_KEY

[location]
latitude = 51.9851
longitude = 5.8987
```

In CI the same values come from environment variables or repository secrets: `ENCRYPTION_KEY`, `HMAC_KEY`,
`ENTSOE_API_KEY`, `TENNET_API_KEY`, and optionally `NED_API_KEY`, `ALPHA_VANTAGE_API_KEY`, `GIE_API_KEY`; the emergency workflow also needs `PAT` (repo scope).

## Related

[Augur](https://github.com/ducroq/augur) forecasts Dutch electricity prices from these files and hosts the
dashboard, https://energy.jeroenveen.nl. It decrypts with the same two keys.

MIT License, see [LICENSE](LICENSE). Questions: [issues](https://github.com/ducroq/energydatahub/issues).
