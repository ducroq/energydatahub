---
stack: Python 3.12, asyncio/aiohttp, pandas, GitHub Actions CI/CD
status: Production
repo: github.com/ducroq/energydatahub
framework: agent-ready-projects v1.57.0   # a NUMBER, not a status — never write "current" here; the framework's release cadence falsifies the adjective, not the pin
---

# energyDataHub

Automated energy market data collection platform for electricity price prediction at HAN University of Applied Sciences. Collects from 15+ APIs (ENTSO-E, NED, weather, gas/carbon markets) into encrypted JSON, committed to `docs/` on `main` for downstream ML consumers (Augur).

## Before You Start

| When | Read |
|------|------|
| Picking up where the last session left off | `memory/MEMORY.md` — **the index itself, not the topic files it lists**. Only this row loads it: keep it near the top. |
| Starting any session | Run `/update-drift`. |
| Adding a new collector | An FMEA first (example: `memory/archive/fmea-border-capacity.md`); its checks ship with the feed. `collectors/base.py` (pattern), `collectors/entsoe_hydro.py` (minimal example), `collectors/entsoe_capacity.py` (raw requests, time budget). Use `raise_if_permanent` from `collectors/_http_classifier.py` in `_fetch_raw_data`. **Shared host: pass `host_breaker_key`.** |
| Adding a published dataset | Run `tests/unit/test_published_feed_registries.py --no-cov`: it names every publish list you missed. What it cannot see: `memory/project_published_dataset_checklist.md`. **A missed list silently breaks publishing.** |
| Changing data output format | `utils/schema_registry.py`. **Any shape change = version bump + migration + changelog entry**; `scripts/detect_schema_drift.py` enforces it. |
| Modifying the daily collection | `scripts/run_collection.sh` header (runs on sadalsuud; reinstall per `scripts/systemd/README.md`). |
| Modifying the emergency workflow or a gate's place in a run | `.github/workflows/collect-data.yml` (`docs/CI_CD_SETUP.md`). **Do not add a second blocking gate**: the drift tripwire runs before publish, so any block costs the day; new detection lands as warn + alert. Declined, do not rebuild: drift-gate time box, 90% volatility floor (`memory/archive/project_session_2026_09_04.md`). |
| Adding or changing a gate | Name which of {presence, structure, span, values} it covers: `utils/data_quality.py` = presence + values, `utils/shape_signature.py` = structure, `utils/span_signature.py` = span. 96 and 192 records hash identically. Decide detection and blocking separately. |
| Debugging data quality issues | `utils/data_quality.py` (escalation: the comments at `UPSTREAM_EMPTY_ESCALATION_RUNS` and `PERSISTENT_ISSUE_RUNS`). `DATASET_MISSING_SEVERITY` is the one severity registry; "empty" **counts points**, not `not ds.data`. `collector_errors` holds each failed collector's HTTP status + scrubbed body. |
| A data incident, or choosing which quality check to build | `memory/fmea.md`: map the incident to a row (or add one), re-score; its ranked list says what to build next |
| Stuck or debugging something weird | `memory/gotcha-log.md` |
| About to act on "it's probably transient" / "that's probably safe" | `memory/hypothesis-log.md` |
| Picking up work that spans sessions | `memory/work-items/README.md`: create a work item at the *start* of anything spanning >2 sessions |
| Before committing | Run `/review-changes` (user-global skill; this repo's half is `.claude/review-profile.md`) |
| Bumping the published data schema | Run `/release` — stops before the run that publishes. User-typed only. |
| A task is done, before clearing the context | Run `/savepoint` (block below); at the end of a session `/curate` |
| Monthly or after major restructuring | Run `/audit-context` |

## Hard Constraints

- **No narrative here**: a fact or a rule in a line or two; history goes in `memory/` or `git log`.
- All timestamps normalized to Europe/Amsterdam timezone
- All published data encrypted with AES-CBC + HMAC-SHA256 (keys in secrets.ini / GitHub Secrets)
- Never commit secrets.ini or API keys — use environment variables in CI
- Schema changes must be backward-compatible (see `utils/schema_registry.py` migration chain)
- Collectors must inherit from BaseCollector
- Never claim tests pass without running them: `scripts/run_tests.sh` (about a minute; use the venv, system python lacks `pytest-cov`). **Never point pytest at `tests/manual/`**: live APIs and quotas.
- **Tests are not modified to make them pass.** If a test is wrong, say so and stop. Sole exception: a schema bump's version literal, as narrowly as `/release` spells out.
- **The hook (`.claude/hooks/verify_edit.py`) is a backstop, not a guarantee.** A Bash rewrite (`sed -i`, heredoc, `git checkout`) is never verified, it does not watch `pytest.ini` or `requirements.txt`, and a file with no mapped test (e.g. `tests/conftest.py`) gets only a fallback suite. Coverage map in its docstring. Run the full suite before committing.

## Architecture

What a file name won't tell you; module docstrings carry the rest.

```
data_fetcher.py              # Orchestrator
collectors/
  base.py                    # BaseCollector. NonRetryableError = permanent; UpstreamNoDataError = source
                             # healthy, no data (no breaker trip). Use `_add_quality_issue()`.
  _host_breaker.py           # Process-wide breaker keyed by HOST (#52), opt-in via host_breaker_key
  _entsoe_shared.py / _openmeteo_shared.py   # Metadata publishes DELIVERED zones/locations (measured on
                             # PARSED data), never configured ones; Open-Meteo also: shared semaphore,
                             # 429 budget, module-wide cooldown
utils/
  shape_signature.py         # STRUCTURE fingerprint. The sidecar is the BASELINE (advances on pass);
                             # the .jsonl is HISTORY (every run). Don't conflate.
  span_signature.py          # SPAN fingerprint: per-member day counts, shortfall-only, reports its denominator
scripts/
  detect_schema_drift.py     # Drift tripwire. Within-feed drift fails; catalog, volatile and member drift
                             # (MEMBER_MAPPED_FEEDS, NESTED_SERIES_FEEDS) warn, never on CRITICAL_FEEDS; field drift (#79) warns,
                             # on critical feeds only per FIELD_DRIFT_CRITICAL_EXCEPTIONS, and is
                             # alarmed (mail); diagnostic-only diffs are not drift
  explain_shape_hash.py      # After a drift block: which field was missing
  run_collection.sh          # THE daily run: sadalsuud, 19:30 Dutch time (scripts/systemd/README.md). Its log holds
                             # API keys. watch_collection.sh on situla mails at 06:15 if a slot is missing
  report_span_shortfall.py   # Span check — ALWAYS exits 0, an alarm not a gate
data/                        # yymmdd_HHMMSS_*.json + current copies + committed sidecars (_shape_signatures,
                             # _shape_observations.jsonl, _upstream_empty_streak, _span_shortfalls, _issue_streak)
docs/                        # PUBLISH ROOT, public via raw.githubusercontent.com (Pages off). No internal notes here;
                             # a new file must be listed in tests/unit/test_publish_root.py
memory/                      # Tracked agent memory; archive/ is not read by default
.claude/                     # hooks/verify_edit.py + settings.json wiring, review-profile.md, skills/release/.
                             # Other skills are user-global.
.github/                     # dependabot.yml: weekly bumps; every action is SHA-pinned — keep it so
```

## Key Paths

| Path | What it is |
|------|-----------|
| `.claude/hooks/verify_edit.py` | Compile check + mapped unit tests; exit 2 + stderr on failure. Needs PyYAML for the workflow branch. <!-- verify: echo '{"tool_input":{"file_path":"collectors/base.py"}}' \| .claude/hooks/verify_edit.py; rc=$?; echo "hook exit $rc (expect 0)"; [ $rc -eq 0 ] --> |

## How to Work Here

```bash
# Run all tests, in parallel; without tests/manual/ and the `manual` marker (live ENTSO-E, can hang)
scripts/run_tests.sh

# Run data collection locally (needs secrets.ini)
venv/bin/python data_fetcher.py

# Backfill the one-day feeds of a run that failed to publish (then: git add -f data/<yymmdd>_235959_*.json)
venv/bin/python scripts/backfill_missed_run.py --run-date YYYY-MM-DD --dry-run

# Run data quality backtest on historical files
venv/bin/python tests/backtest_data_quality.py

# Check schema drift locally (after a `venv/bin/python data_fetcher.py` run)
venv/bin/python scripts/detect_schema_drift.py --previous-ref HEAD --warn-only

# Emergency collection on GitHub: only when sadalsuud is down, and NOT between 13:23 UTC and 18:30
# Dutch time (a short publish is WORSE for Augur than none, #74); in the morning it collects last
# evening's slot. Otherwise: sudo systemctl start edh-collect there.
gh workflow run "Collect and Publish Data"

```

## Commit Conventions

Imperative mood, concise (`Fix EnergyZero hour-00 edge case`).

## Savepoint
- Handoff: memory/MEMORY.md § In flight (cap 2500 bytes)
- Handoff lives in: this repo's git
- Commit route: direct
- Blocking checks: none
- Preserve: the "Present-empty guard rollout" work-item line
- Mandatory steps: none
