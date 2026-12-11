# CI/CD

## Tests (`.github/workflows/test.yml`)

Runs on pushes to `main` that touch code (data-only pushes are skipped) and on every pull request. Python 3.12, as in production. Locally:

```bash
venv/bin/python -m pytest tests/ -x
```

The coverage floor is in `pytest.ini`.

## Daily collection: sadalsuud (since 2026-12-11)

`scripts/run_collection.sh`, started by `edh-collect.timer` at 19:30 Dutch time with retries through the night; its header holds the rules. Units are in `scripts/systemd/`. After changing `run_collection.sh`, `collection_alert.sh` or a unit, install the copy again (see `scripts/systemd/README.md`).

It does not deploy GitHub Pages: read `raw.githubusercontent.com/ducroq/energydatahub/main/docs/` instead.

## Emergency workflow (`.github/workflows/collect-data.yml`)

Manual `workflow_dispatch` only, for when sadalsuud is down, and not between 13:23 UTC and 18:30 Dutch time: that publishes a short slot. In the morning it collects last evening's slot. It collects, runs the gates, commits the encrypted JSON and deploys GitHub Pages.

## GitHub Pages

The Pages source is "GitHub Actions" (`build_type: workflow`), so nothing deploys on a push: only the `deploy` job of the emergency workflow does. That job tries `actions/deploy-pages` three times (60 s and 120 s apart), because GitHub sometimes answers "Deployment failed, try again later". A re-run of a failed deploy repeats the same stuck deployment; a new attempt inside the run does not. `concurrency: pages` keeps deploys in sequence.
