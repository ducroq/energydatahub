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
- **#79 field drift may downgrade `load_forecast` (critical), for `load_actual`/`forecast_error` only** (2026-12-08, Jeroen). Augur reads only NL's `load_forecast` field (grep of augur `ml/`, 2026-12-08). Any other critical feed or field still enforces: `FIELD_DRIFT_CRITICAL_EXCEPTIONS` in `scripts/detect_schema_drift.py`. Recheck Augur before adding an entry.
- **`generation_mix` field drift warns when another zone still carries the lost field** (2026-12-27, Jeroen); lost everywhere, or carried by one zone only, it blocks once. The feed stays eligible for derived volatility, or such a break would block all feeds on every run. Why and until when: the comment at `PER_FIELD_DRIFT_FEEDS`, `scripts/detect_schema_drift.py`.
- **A missing NED series warns, never blocks** (2026-12-28, Jeroen): `NESTED_SERIES_FEEDS`. Accepted price: a whole class (`forecast` or `actual`) leaving all three types only warns too.
- **`DATASET_MISSING_SEVERITY['entsoe'] = 'critical'` is load-bearing for Augur's training target — do not relax it without telling them first.** With entsoe absent, Augur's consolidate falls back to elspot, then epex. Where elspot is missing too, the target is epex (Austrian, +16 EUR/MWh level bias, measured 2026-09-01); the fail-closed gate bounds that. A partial price feed would not save the vintage: `load_forecast` is entsoe-only and an Augur feature.
- **Publish what was DELIVERED, never what was configured.** Measure at `_validate_data` against the parsed data, not at `_fetch_raw_data`: a zone/location can fetch and still be dropped by the parser. Done for locations (`_openmeteo_shared.record_location_delivery`) and bidding zones (`_entsoe_shared.record_zone_delivery`). Borders too, since 2026-12-28 (#54).

## Rulings (Jeroen)

- **Critical list** (12-28): `weather_forecast_multi_location` is off `CRITICAL_FEEDS`; a graced feed never goes on it (#72, #46).
- **Closed as not needed** (12-28), do not rebuild without the reopen reason in the issue: #48, #56, #71, #2 (JAO), #21 (Liander). `load_forecast` and prices span today and tomorrow on purpose (#33).
- **Collection** (12-11): the GitHub schedule stays off, no fallback; no `publish-failure` issues (augur#49). A persistent-issue note in commit subjects is fine (12-12).
- **TenneT**: same key as sadalsuud; settlement 429 retry stays (12-12); one burst retry per run, then spaced windows; one extra call and up to ~12 min slower accepted (12-14). Retries of a short slot degrading TenneT: accepted 12-12. Retries reuse a complete day (`b379b785`, 12-19); a held slot's night retry can still spend the next slot's calls: left as is (#108, 12-31).
- **Prices**: `imbalance_price` bound +-15000 EUR/MWh (12-14); epex is labelled AT, entsoe_de DE_LU (12-13).
- **generation_mix**: hydro types kept (#104 closed); #103 repairs only known-bug files (12-13).
- **FMEA**: in `memory/`, scored H/M/L, owner Jeroen (12-12). A new feed gets its own before it is built (12-31).
- **The repo stays public** (12-31): reading and forking are fine; feeds stay encrypted, and any new file with real data must be too.
- **Old carbon prices** (from 2026-03-20) stay uncorrected in the archive; documented as unusable (12-28).

## Collectors on a shared host

- OpenMeteo `OPENMETEO_SEMAPHORE_CAP` = collector count (not lower): why is in the `collectors/_openmeteo_shared.py` docstring.
- **Multi-collector concurrent upstream pattern**: assume rate limits, CDN cooldowns, and "no data" 4xx that look transient. (1) shared semaphore cap ≥ collector count, (2) per-location retry with exponential backoff, (3) `raise_if_permanent` for 422/400/401/403/404 — any permanent exit from `_fetch_raw_data` MUST raise `NonRetryableError`, never plain `Exception`/`ValueError`, or the outer retry loop catches it, (4) pass `host_breaker_key`, and classify "answered fine, no rows" as non-host or a healthy source trips the breaker.

- GitHub Actions minutes are one 3,000/month budget for the whole account: check it before adding a workflow or schedule. Data-only pushes skip `test.yml` for that reason.

## Building and trusting guards

- **Parallel hard-coded registries**: two or more lists keyed on the same identifier (any language/format) → when adding the third item, collapse them OR add a test asserting they match. The publish lists have that test: `tests/unit/test_published_feed_registries.py`.
- **Warn-only bedding-in**: before flipping a guard to fail-mode, read the warnings it emitted, don't count green runs. Exercise introspection tools on real published payloads, not only fixtures.
- **A check reports its DENOMINATOR, not just its verdict**: "0 problems found" ≠ "0 problems findable". Emit `M of N judged` from the code, gate downstream consumers on a `checked` flag that is false when nothing was judged, and assert the denominator in tests. Shape: `utils/span_signature.py::evaluate_spans`, `scripts/report_span_shortfall.py`.
- **Silent quality-gate skip**: a registered behaviour can no-op at a downstream layer, and the absence looks like clean data. When wiring a new field/check/signal, **trace it end-to-end until you observe it on disk or in the operator log**; "registered = surfaced" is not evidence. When overriding a BaseCollector method, audit the whole contract (reset → fetch → parse → normalize → validate → metadata → inject → dataset).
- **Derive classifications from history, don't hand-maintain exception lists**: when adding the Nth entry to an allowlist for the same recurring class, ask whether membership can be computed from observed state (as `detect_schema_drift.py::derive_volatile_feeds()` does). **Limit**: a history-derived classifier learns only from observations that get *recorded* — check that the failing path still writes the evidence (H3), and that what the gate stops counting the classifier also stops counting.
- **Guard signal integrity — always-red is as corrosive as always-green**. Before shipping a guard, see it pass on known-good input AND fail on known-bad. Ablate (revert the predicate, delete the entry) and see red. A grep and a `<!-- verify -->` probe are guards too.
- **Reconstruct an opaque hash flip, don't infer it**: `scripts/explain_shape_hash.py <feed> <hash>` names lost fields. No match: re-fetch the same window upstream and compare shapes until the failing hash matches byte-exactly.
- **Testing concurrent retries**: a fake clock that sums `asyncio.sleep` is sound for one task only; for concurrent tasks scale real time down. Always run a regression test against the unfixed code first.

## Framework adoption declines (do not re-derive)

- Cheaper review tiers (v1.45.1, v1.50.0 `Reviewer model`): declined; the extra lenses caught blockers the tests missed (08-14, 09-10, 09-21). Revisit only with a measured comparison here.
- `tagfree` / tag-based steps in `release` (v1.21.0, v1.34.0 #94, v1.43.0, v1.48.0, v1.51.0, v1.53.0): not applicable — no git tags, and Augur holds no copy of an artifact.
