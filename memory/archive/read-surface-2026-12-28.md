# CLAUDE.md and project_active_decisions.md, verbatim before the 2026-12-28 pruning

~~~~markdown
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
| Picking up where the last session left off | `memory/MEMORY.md` — **the index itself, not the topic files it lists**. Nothing loads it automatically; this row is the only thing that does, so keep it near the top. |
| Starting any session | Run `/update-drift` — triages framework releases since the stamp; stops before editing anything normative. |
| Adding a new collector | `collectors/base.py` (pattern), `collectors/entsoe_generation.py` (good example), `collectors/entsoe_hydro.py` (minimal). Use `raise_if_permanent` from `collectors/_http_classifier.py` in `_fetch_raw_data`. **Shared host: pass `host_breaker_key`.** |
| Adding a published dataset | Run `tests/unit/test_published_feed_registries.py --no-cov`: it names every publish list you missed. What it cannot see: `memory/project_published_dataset_checklist.md`. **A missed list silently breaks publishing.** |
| Changing data output format | `utils/schema_registry.py`. **Any shape change = version bump + migration + changelog entry**; `scripts/detect_schema_drift.py` enforces it. |
| Modifying the daily collection | `scripts/run_collection.sh` header (runs on sadalsuud; reinstall per `scripts/systemd/README.md`). |
| Modifying the emergency workflow or a gate's place in a run | `.github/workflows/collect-data.yml` (`docs/CI_CD_SETUP.md`). **Do not add a second blocking gate**: the drift tripwire runs before publish, so any block costs the day; new detection lands as warn + alert. Declined, do not rebuild: drift-gate time box, 90% volatility floor (`memory/archive/project_session_2026_09_04.md`). |
| Adding or changing a gate | Name which of {presence, structure, span, values} it covers: `utils/data_quality.py` = presence + values, `utils/shape_signature.py` = structure, `utils/span_signature.py` = span. 96 and 192 records hash identically. Decide detection and blocking separately. |
| Debugging data quality issues | `utils/data_quality.py`; graces escalate after `UPSTREAM_EMPTY_ESCALATION_RUNS`, recurring issues mail after `PERSISTENT_ISSUE_RUNS` (comments at each constant). `DATASET_MISSING_SEVERITY` is the one severity registry; "empty" **counts points**, not `not ds.data`. `collector_errors` holds each failed collector's HTTP status + scrubbed body. |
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

- **Lead with the point; no narrative.** Each entry here is a fact or a rule in a line or two; how it got that way goes in `memory/` or `git log`.
- All timestamps normalized to Europe/Amsterdam timezone
- All published data encrypted with AES-CBC + HMAC-SHA256 (keys in secrets.ini / GitHub Secrets)
- Never commit secrets.ini or API keys — use environment variables in CI (enforced by GitHub secret-scanning push protection since 2026-06-14; secrets.ini is gitignored)
- Schema changes must be backward-compatible (see `utils/schema_registry.py` migration chain)
- Collectors must inherit from BaseCollector — provides retry, circuit breaker, validation
- Never claim tests pass without running them: `scripts/run_tests.sh` (about a minute; use the venv, system python lacks `pytest-cov`). **Never point pytest at `tests/manual/`**: live APIs and quotas.
- **Tests are not modified to make them pass.** If a test is wrong, say so and stop: the hook's failing-test pressure is what produces a loosened assertion or a `@pytest.mark.skip`. Sole exception: a schema bump's version literal, as narrowly as `/release` spells out.
- **The hook (`.claude/hooks/verify_edit.py`) is a backstop, not a guarantee.** A Bash rewrite (`sed -i`, heredoc, `git checkout`) is never verified, it does not watch `pytest.ini` or `requirements.txt`, and a file with no mapped test, such as `tests/conftest.py` (resets the host-breaker registry; a break silently un-isolates every ENTSO-E test), gets only a fallback suite. Coverage map in its docstring. Run the full suite before committing.

## Architecture

What a file name won't tell you, not a full list; module docstrings carry the rest.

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
  explain_shape_hash.py      # Which field was missing when the drift gate blocked: feed + blocked hash
  run_collection.sh          # THE daily run: sadalsuud, 19:30 Dutch time (scripts/systemd/README.md). Its log holds
                             # API keys. watch_collection.sh on situla mails at 06:15 if a slot is missing
  report_span_shortfall.py   # Span check — ALWAYS exits 0, an alarm not a gate
data/                        # yymmdd_HHMMSS_*.json + current copies + committed sidecars (_shape_signatures,
                             # _shape_observations.jsonl, _upstream_empty_streak, _span_shortfalls, _issue_streak)
docs/                        # PUBLISH ROOT, public via raw.githubusercontent.com (Pages off). No internal notes here;
                             # a new file must be listed in tests/unit/test_publish_root.py
memory/                      # Tracked agent memory; archive/ is not read by default
.claude/                     # hooks/verify_edit.py + settings.json wiring, review-profile.md, skills/release/.
                             # Every other skill named here is user-global.
.github/                     # dependabot.yml: weekly bumps; every action is SHA-pinned — keep it so
  workflows/
    collect-data.yml         # Manual emergency route; the daily run is scripts/run_collection.sh
```

## Key Paths

| Path | What it is |
|------|-----------|
| `tests/` | Unit + integration tests <!-- verify: venv/bin/python -m pytest tests/ --collect-only -q \| tail -1 --> |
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

# Exercise the verification hook, pass AND fail: recipe in the docstring of .claude/hooks/verify_edit.py

# Re-derive the user-global skills after pulling agent-ready-projects
cd ~/repos/agent-ready-projects && ./scripts/install-global-skills.sh --check ~/repos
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
~~~~

~~~~markdown
---
name: active-decisions
description: Standing architectural decisions and promoted patterns (moved out of MEMORY.md 2026-10-05)
metadata:
  type: project
---

# Active decisions

Read before changing severities, adding a collector against a shared host, adding a registry entry, or building/loosening a guard. Rule + pointer only; the incidents and measurements behind each are verbatim in `memory/archive/project_active_decisions-2026-12-08.md`.

## Data and storage

- Time resolution: store each source at native resolution, defer alignment to consumers — see [ADR-001](../docs/decisions/ADR-001-time-resolution-strategy.md)
- **#79 field drift may downgrade `load_forecast` (critical), for `load_actual`/`forecast_error` only** (2026-12-08, Jeroen). Augur reads only NL's `load_forecast` field (augur `ml/data/consolidate.py::parse_load_file`; nothing in augur `ml/` reads the actuals, grep 2026-12-08). Any other critical feed or field still enforces: `FIELD_DRIFT_CRITICAL_EXCEPTIONS` in `scripts/detect_schema_drift.py`. Recheck Augur before adding an entry.
- **`generation_mix` field drift warns when another zone still carries the lost field** (2026-12-27, Jeroen); lost everywhere, or carried by one zone only, it blocks once. The feed stays eligible for derived volatility, or such a break would block all feeds on every run. Why and until when: the comment at `PER_FIELD_DRIFT_FEEDS`, `scripts/detect_schema_drift.py`.
- **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them first.** With entsoe absent, Augur's consolidate falls back to elspot, then epex (order changed there 2026-12-19). Elspot carries D+1 since slot 2026-12-23 (#34, confirmed); where it is missing, the target is epex (Austrian, +16 EUR/MWh level bias, measured 2026-09-01). The fail-closed gate is what bounds that. Publishing a partial price feed would not save the vintage either: `load_forecast` is entsoe-only and in Augur's `FEATURE_COLUMNS`.
- **Publish what was DELIVERED, never what was configured.** Measure at `_validate_data` against the parsed data, not at `_fetch_raw_data`: a zone/location can fetch and still be dropped by the parser. Done for locations (`_openmeteo_shared.record_location_delivery`) and bidding zones (`_entsoe_shared.record_zone_delivery`). The time axis is only checked by the span alarm (`utils/span_signature.py`).

## Rulings (Jeroen)

- **Collection** (12-11): the GitHub schedule stays off, no fallback; no `publish-failure` issues (augur#49). A persistent-issue note in commit subjects is fine (12-12).
- **TenneT**: same key as sadalsuud; settlement 429 retry stays (12-12); one burst retry per run, then spaced windows; one extra call and up to ~12 min slower accepted (12-14). Retries of a short slot degrading TenneT: accepted 12-12. Retries reuse a complete day (`b379b785`, 12-19, his go); what that leaves open is #108.
- **Prices**: `imbalance_price` bound +-15000 EUR/MWh (12-14); epex is labelled AT, entsoe_de DE_LU (12-13).
- **generation_mix**: hydro types kept (#104 closed); #103 repairs only known-bug files (12-13).
- **FMEA**: in `memory/`, scored H/M/L, owner Jeroen (12-12).

## Collectors on a shared host

- OpenMeteo `OPENMETEO_SEMAPHORE_CAP` = collector count (not lower) — empirically required to avoid the CDN per-source cooldown hitting late-scheduled collectors. See `collectors/_openmeteo_shared.py` docstring.
- **Multi-collector concurrent upstream pattern** (6 incidents): a new collector on a host other collectors already hit should assume per-source rate limits, CDN cooldowns, and "no data" 4xx that look transient. Prescription: (1) shared semaphore cap ≥ collector count, (2) per-location retry with exponential backoff, (3) `raise_if_permanent` for 422/400/401/403/404 — any permanent exit from `_fetch_raw_data` MUST raise `NonRetryableError`, never plain `Exception`/`ValueError`, or the outer retry loop catches it, (4) pass `host_breaker_key`, and classify "answered fine, no rows" as non-host or a healthy source trips the breaker.

- GitHub Actions minutes are one 3,000/month budget for the whole account: check it before adding a workflow or schedule. Data-only pushes skip `test.yml` for that reason.

## Building and trusting guards

- **Parallel hard-coded registries**: two or more lists keyed on the same identifier (any language/format) → when adding the third item, collapse them OR add a test asserting they match. The publish lists have that test: `tests/unit/test_published_feed_registries.py`.
- **Warn-only bedding-in**: before flipping a guard to fail-mode, read the warnings it emitted, don't count green runs. Exercise introspection tools on real published payloads, not only fixtures.
- **A check reports its DENOMINATOR, not just its verdict**: "0 problems found" ≠ "0 problems findable". Emit `M of N judged` from the code, gate downstream consumers on a `checked` flag that is false when nothing was judged, and assert the denominator in tests. Shape: `utils/span_signature.py::evaluate_spans`, `scripts/report_span_shortfall.py`.
- **Silent quality-gate skip**: a registered behaviour can no-op at a downstream layer, and the absence looks like clean data. When wiring a new field/check/signal, **trace it end-to-end until you observe it on disk or in the operator log**; "registered = surfaced" is not evidence. When overriding a BaseCollector method, audit the whole contract (reset → fetch → parse → normalize → validate → metadata → inject → dataset). Signature: unit tests green, live run silently drops the field.
- **Derive classifications from history, don't hand-maintain exception lists**: when adding the Nth entry to an allowlist for the same recurring class, ask whether membership can be computed from observed state (as `detect_schema_drift.py::derive_volatile_feeds()` does). **Limit**: a history-derived classifier learns only from observations that get *recorded* — check that the failing path still writes the evidence (H3), and that what the gate stops counting the classifier also stops counting.
- **Guard signal integrity — always-red is as corrosive as always-green**: a guard that always fires gets disabled, and the disable is permanent. Before shipping a guard, see it pass on known-good input AND fail on known-bad. Ablate (revert the predicate, delete the entry) and see red. A grep and a `<!-- verify -->` probe are guards too.
- **Reconstruct an opaque hash flip, don't infer it**: `scripts/explain_shape_hash.py <feed> <hash>` names lost fields. No match: re-fetch the same window upstream and compare shapes until the failing hash matches byte-exactly.
- **Testing concurrent retries**: a fake clock that sums `asyncio.sleep` is sound for one task only; for concurrent tasks scale real time down. Always run a regression test against the unfixed code first.

## Framework adoption declines (do not re-derive)

- Cheaper review tiers (v1.45.1 "cheaper HIGH", v1.50.0 `Reviewer model`): declined. Here the extra lenses repeatedly caught blockers the others and the tests missed (08-14, 09-10, 09-21). Revisit only with a measured comparison on this repo's own diffs.
- `tagfree` / tag-based steps in `release` (v1.43.0, v1.48.0, v1.51.0, v1.53.0): not applicable — this repo cuts no git tags.
~~~~
