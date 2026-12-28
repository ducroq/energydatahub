# CI/CD

## Tests (`.github/workflows/test.yml`)

Runs on pushes to `main` that touch code (data-only pushes are skipped) and on every pull request. Python 3.12, as in production. Locally:

```bash
scripts/run_tests.sh
```

The coverage floor is in `pytest.ini`.

## Daily collection: sadalsuud (since 2026-12-11)

`scripts/run_collection.sh`, started by `edh-collect.timer` at 19:30 Dutch time with retries through the night; its header holds the rules. Units are in `scripts/systemd/`. After changing `run_collection.sh`, `collection_alert.sh` or a unit, install the copy again (see `scripts/systemd/README.md`).

Consumers read `raw.githubusercontent.com/ducroq/energydatahub/main/docs/`. GitHub Pages is off (2026-12-12).

## Emergency workflow (`.github/workflows/collect-data.yml`)

Manual `workflow_dispatch` only, for when sadalsuud is down, and not between 13:23 UTC and 18:30 Dutch time: that publishes a short slot. In the morning it collects last evening's slot. It collects, runs the gates and commits the encrypted JSON. `concurrency: collect` keeps runs in sequence. Its last step calls the dashboard's Netlify build hook (secret `NETLIFY_BUILD_HOOK`) and does not fail the run when that goes wrong. The daily run has no hook set: the dashboard rebuilds when Augur pushes.
