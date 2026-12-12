---
stack: Python 3.12, asyncio/aiohttp, pandas, GitHub Actions CI/CD
status: Production (daily automated collection since Oct 2024)
repo: github.com/ducroq/energydatahub
framework: agent-ready-projects v1.57.0   # a NUMBER, not a status — never write "current" here; the framework's release cadence falsifies the adjective, not the pin
---

# energyDataHub

Automated energy market data collection platform for electricity price prediction at HAN University of Applied Sciences. Collects from 15+ APIs (ENTSO-E, NED, weather, gas/carbon markets) into encrypted JSON, committed to `docs/` on `main` for downstream ML consumers (Augur).

<!-- Thinned 2026-10-06 (read-surface pass 2). The pre-thinning text, with the incident
     history behind each rule, is verbatim in memory/archive/claude-md-2026-10-06.md. -->

## Before You Start

| When | Read |
|------|------|
| Picking up where the last session left off | `memory/MEMORY.md` — **the index itself, not the topic files it lists**. Nothing loads it automatically; this row is the only thing that does, so keep it near the top. |
| Starting any session | Run `/update-drift` — triages framework releases since the stamp; stops before editing anything normative. |
| Adding a new collector | `collectors/base.py` (pattern), `collectors/entsoe_generation.py` (good example), `collectors/entsoe_hydro.py` (minimal). Use `raise_if_permanent` from `collectors/_http_classifier.py` in `_fetch_raw_data`. **If the host is already hit by another collector, pass `host_breaker_key`** — per-instance breakers cannot see a host-wide outage. |
| Adding a published dataset | Run `tests/unit/test_published_feed_registries.py --no-cov`: it names every publish list you missed. What it cannot see: `memory/project_published_dataset_checklist.md`. **A missed list silently breaks publishing.** |
| Changing data output format | `utils/data_types.py`, `utils/schema_registry.py`. **Any shape change = bump `CURRENT_SCHEMA_VERSION` + add `_migrate_X_to_Y` + a SCHEMA_CHANGELOG entry**; `scripts/detect_schema_drift.py` enforces it. |
| Modifying the daily collection | `scripts/run_collection.sh` header (runs on sadalsuud; reinstall per `scripts/systemd/README.md`). |
| Modifying the emergency workflow or a gate's place in a run | `.github/workflows/collect-data.yml` (`docs/CI_CD_SETUP.md`). **Do not add a second blocking gate**: the drift tripwire runs before publish, so any block costs the day; new detection lands as warn + alert. Measured and declined, do not rebuild: drift-gate time box, 90% volatility floor (`memory/archive/project_session_2026_09_04.md`). |
| Adding or changing a gate | Name which of {presence, structure, span, values} it covers: `utils/data_quality.py` = presence + values, `utils/shape_signature.py` = structure, `utils/span_signature.py` = span. 96 and 192 records hash identically. Decide detection and blocking separately. |
| Debugging data quality issues | `utils/data_quality.py`: `DATASET_MISSING_SEVERITY` is the one severity registry. Two graces downgrade to warning — upstream-empty critical feeds, and `PRESENT_EMPTY_GRACE_FEEDS` via `present_empty_feeds()` (**counts points**, not `not ds.data`) — and both escalate after `UPSTREAM_EMPTY_ESCALATION_RUNS`=3 consecutive runs (`data/_upstream_empty_streak.json`). Membership is the failure mode, not the vendor. Any warning-or-worse issue recurring `PERSISTENT_ISSUE_RUNS`=3 slots is listed in the report's `persistent_issues` and mailed, never blocking; `collector_errors` holds each failed collector's HTTP status + scrubbed body. |
| Working with encryption/publish | `utils/secure_data_handler.py`, `docs/CI_CD_SETUP.md` |
| A data incident, or choosing which quality check to build | `memory/fmea.md`: map the incident to a row (or add one), re-score; its ranked list says what to build next |
| Stuck or debugging something weird | `memory/gotcha-log.md`; resolved entries in `memory/archive/gotcha-log-archive.md` |
| About to act on "it's probably transient" / "that's probably safe" | `memory/hypothesis-log.md` — open positions and the method that would settle each |
| Picking up work that spans sessions | `memory/work-items/` — create one at the *start* of anything spanning >2 sessions (`memory/work-items/README.md`) |
| Before committing | Run `/review-changes` (user-global skill; this repo's half is `.claude/review-profile.md`) |
| Bumping the published data schema | Run `/release` — stops before the run that publishes. User-typed only. |
| A task is done, before clearing the context | Run `/savepoint` (block below). Lighter than `/curate`. |
| Ending a session | Run `/curate` |
| Monthly or after major restructuring | Run `/audit-context` |

## Hard Constraints

- **Lead with the point; no narrative.** Each entry in this file is a fact or a rule in a line or two. How it got that way goes in `memory/` or `git log`: this file is loaded every session.
- All timestamps normalized to Europe/Amsterdam timezone
- All published data encrypted with AES-CBC + HMAC-SHA256 (keys in secrets.ini / GitHub Secrets)
- Never commit secrets.ini or API keys — use environment variables in CI (enforced by GitHub secret-scanning push protection since 2026-06-14; secrets.ini is gitignored)
- Schema changes must be backward-compatible (see `utils/schema_registry.py` migration chain)
- Collectors must inherit from BaseCollector — provides retry, circuit breaker, validation
- Never claim tests pass without running them: `venv/bin/python -m pytest tests/ -x`. System python fails with `unrecognized arguments: --cov=.` (no `pytest-cov`), which is not a config bug. The uv venv has no `pip`: `uv pip install --python venv/bin/python -r requirements.lock` (the lock pins exact versions, as production installs; `requirements.txt` gives ranges).
- **Tests are not modified to make them pass.** If a test is wrong, say so and stop: the hook's failing-test pressure is what produces a loosened assertion or a `@pytest.mark.skip`. Sole exception: a schema bump's version literal, as narrowly as `/release` spells out.
- **The hook (`.claude/hooks/verify_edit.py`) is a backstop, not a guarantee.** It fires on `Edit`/`Write`/`MultiEdit` only — a Bash rewrite (`sed -i`, heredoc, `patch`, `git checkout`) is never verified. It covers `collectors/ utils/ scripts/ tests/ data_fetcher.py` + workflow YAML only: not `pytest.ini`, `requirements.txt`, `tests/conftest.py` (resets the host-breaker registry; a break silently un-isolates every ENTSO-E test) or itself. A file with no mapped test falls back to a suite that may not import it. Exit 0 is never a coverage claim: run the full suite before committing.

## Architecture

The map plus what a file name won't tell you; module docstrings carry the rest. Unlisted files are one-per-source collectors or plain utilities.

```
data_fetcher.py              # Orchestrator: collectors via async gather, save, shape-signature sidecar
collectors/
  base.py                    # BaseCollector. NonRetryableError = permanent; UpstreamNoDataError = source
                             # healthy, no data (no breaker trip). Use `_add_quality_issue()`.
  _host_breaker.py           # Process-wide breaker keyed by HOST (#52), opt-in via host_breaker_key
  _http_classifier.py        # raise_if_permanent: 422/400/401/403/404 → NonRetryableError
  _entsoe_shared.py / _openmeteo_shared.py   # Metadata publishes DELIVERED zones/locations (measured on
                             # PARSED data), never configured ones; Open-Meteo also: shared semaphore,
                             # 429 budget, module-wide cooldown
  googleweather.py / openweather.py / meteoserver.py   # RETIRED — kept for cold revert
utils/
  data_types.py              # {metadata, data} envelope
  shape_signature.py         # STRUCTURE fingerprint. The sidecar is the BASELINE (advances on pass);
                             # the .jsonl is HISTORY (every run). Don't conflate.
  span_signature.py          # SPAN fingerprint: per-member day counts, shortfall-only, reports its denominator
scripts/
  detect_schema_drift.py     # Drift tripwire. Within-feed drift fails; catalog, volatile and member drift
                             # (MEMBER_MAPPED_FEEDS) warn, never on CRITICAL_FEEDS; field drift (#79) warns,
                             # on critical feeds only per FIELD_DRIFT_CRITICAL_EXCEPTIONS, and is
                             # alarmed (mail); diagnostic-only diffs are not drift
  run_collection.sh          # THE daily run: sadalsuud, 19:30 Dutch time (scripts/systemd/README.md). Its log holds
                             # API keys. watch_collection.sh on situla mails at 06:15 if a slot is missing
  report_span_shortfall.py   # Span check — ALWAYS exits 0, an alarm not a gate
  backfill_entsoe.py         # BROKEN on v2.2+ files (#57) — dry-run only
  smoketest_alerting.sh      # Six-link alerting smoke test against the real repo, self-cleaning
  probe_*.py                 # One-shot diagnostics
data/                        # yymmdd_HHMMSS_*.json + current copies + committed sidecars (_shape_signatures,
                             # _shape_observations.jsonl, _upstream_empty_streak, _span_shortfalls, _issue_streak)
docs/                        # PUBLISH ROOT, public via raw.githubusercontent.com (Pages off). No internal notes here;
                             # a new file must be listed in tests/unit/test_publish_root.py
memory/                      # Tracked agent memory; archive/ is not read by default
.claude/                     # hooks/verify_edit.py + settings.json wiring, review-profile.md, skills/release/.
                             # Every other skill named here is user-global.
.github/                     # dependabot.yml: weekly bumps; every action is SHA-pinned — keep it so
  workflows/
    collect-data.yml         # Manual emergency route; the daily run is scripts/run_collection.sh. slot date → collect →
                             # completeness → quality gate → observation commit → drift gate → span check →
                             # publish → alert
    alerting-selfcheck.yml   # Manual: smoketest with secrets.PAT. Run after rotating the PAT.
```

## Key Paths

| Path | What it is |
|------|-----------|
| `settings.ini` | Public config (location, encryption flag) |
| `secrets.ini` | API keys (gitignored) |
| `tests/backtest_data_quality.py` | Re-runs the quality validators over all historical files (counts issues; the FMEA itself is `memory/fmea.md`) |
| `tests/` | Unit + integration tests <!-- verify: venv/bin/python -m pytest tests/ --collect-only -q \| tail -1 --> |
| `.claude/hooks/verify_edit.py` | Compile check + mapped unit tests; exit 2 + stderr on failure. Needs PyYAML for the workflow branch. <!-- verify: echo '{"tool_input":{"file_path":"collectors/base.py"}}' \| .claude/hooks/verify_edit.py; rc=$?; echo "hook exit $rc (expect 0)"; [ $rc -eq 0 ] --> |

## How to Work Here

```bash
# Run all tests
venv/bin/python -m pytest tests/ -x

# Run data collection locally (needs secrets.ini)
venv/bin/python data_fetcher.py

# Backfill the one-day feeds of a run that failed to publish (then: git add -f data/<yymmdd>_235959_*.json)
venv/bin/python scripts/backfill_missed_run.py --run-date 2026-10-04 --dry-run

# Archive decrypted data into 05. Data/<YYYY-MM>/ (idempotent)
venv/bin/python scripts/archive_to_monthly.py --since 260201

# Run data quality backtest on historical files
venv/bin/python tests/backtest_data_quality.py

# Check schema drift locally (after a `venv/bin/python data_fetcher.py` run)
venv/bin/python scripts/detect_schema_drift.py --previous-ref HEAD --warn-only

# Emergency collection on GitHub: only when sadalsuud is down, and NOT between 13:23 UTC and 18:30
# Dutch time (a short publish is WORSE for Augur than none, #74); in the morning it collects last
# evening's slot. Otherwise: sudo systemctl start edh-collect there.
gh workflow run "Collect and Publish Data"

# Exercise the verification hook, pass AND fail: recipe in the docstring of .claude/hooks/verify_edit.py

# Re-derive the user-global skills after pulling agent-ready-projects
cd ~/repos/agent-ready-projects && ./scripts/install-global-skills.sh --check ~/repos
```

## Commit Conventions

Imperative mood, concise. Examples from history:
- `Add data quality framework, schema registry, and DST-aware calendar features`
- `Update energy data`
- `Fix EnergyZero hour-00 edge case`

## Savepoint
- Handoff: memory/MEMORY.md § In flight (cap 2500 bytes)
- Handoff lives in: this repo's git
- Commit route: direct
- Blocking checks: none
- Preserve: the "Present-empty guard rollout" work-item line
- Mandatory steps: none
