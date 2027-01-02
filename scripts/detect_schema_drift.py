"""
Schema-Drift Detection (CI tripwire for issue #27 Layer A)
-----------------------------------------------------------
Compares the current `data/_shape_signatures.json` (computed by
`data_fetcher.py` after each run) against the previous git commit's
version of the same file. Surfaces any shape change that wasn't
accompanied by a `CURRENT_SCHEMA_VERSION` bump — the systemic guard
against the silent-shape-break failure mode behind PR #20 and #26.

Exit codes:
  0 — no drift detected, OR drift detected but schema_version was
      bumped (the change is properly versioned), OR --warn-only is set,
      OR only catalog drift (feeds added/removed) without a within-feed
      shape change — see "Catalog vs shape drift" below — OR the only
      within-feed drift was on volatile feeds, OR on declared member-mapped
      feeds whose member set changed but whose shape did not (see "Member
      drift" below), OR only gaps (see "Gaps" below).
  1 — within-feed shape drift AND schema_version did NOT change. The
      pipeline shipped a new shape without bumping the version — exactly
      the class of bug this tripwire exists to catch.
  2 — script setup error (missing files, git failure, etc.)

Catalog vs shape drift:
  schema_version captures the envelope/migration shape of existing
  feeds, NOT the feed catalog. A transiently-failing collector
  recovering (feed appears) or a collector being retired (feed
  disappears) is operational and never warrants a version bump. So
  fail-mode reserves exit 1 for `feeds_changed` — within-feed shape
  diffs with no version bump. `feeds_added` and `feeds_removed` always
  surface as warnings, never failures. Without this split, the
  tripwire would fire on every transient collector miss-and-recover.

Diagnostic-key churn (a collector reporting its own degradation):
  `BaseCollector.collect()` attaches `metadata['collector_quality_issues']`
  only when the run raised an issue, so the key arrives on exactly the degraded
  runs and leaves again on the next healthy one. It IS a published key — the
  v2.4 SCHEMA_CHANGELOG documents it on `grid_imbalance` — but documents it as
  **optional**: "may carry a 'balance_delta_synthesised' warning". A key whose
  own changelog entry says *may* cannot be a structural invariant, so its
  presence is a property of the run, not of the shape. `_partition_diagnostic_only()`
  removes a feed from the comparison entirely when its two signatures are equal
  once DIAGNOSTIC_ENVELOPE_KEYS are pruned at every depth.

  This is NOT a downgrade, which is why it has no CRITICAL_FEEDS carve-out
  where the two classes below do: the diff is not drift at all, so there is
  nothing to downgrade. It is classified FIRST, before the clean-pass check, so
  a run whose only diff is the diagnostic key ends clean rather than merely
  warned. Anything else in the diff survives the prune and enforces normally —
  the 2026-09-20 `load_forecast` failure had a real field loss underneath the
  key, which this rule does not excuse (a gap, below). Generalised from `classify_data_member_drift` on
  2026-09-21 (#45, hypothesis-log H7) after that failure measured the second
  shape flip the narrow version could not reach.

Gaps (something of the known shape is missing; 2027-01-02, Jeroen):
  The comparison is against the fullest shape each feed has had (`data/_known_shapes.json`,
  utils/known_shapes.py), not yesterday's. A feed that only LACKS something publishes with a
  warning that names it, and since when, on every run until it is back: the daily run mails
  it, the emergency workflow files a `field-drift` issue. It blocks when an ESSENTIAL_PATHS
  entry is gone (the ENTSO-E NL prices, the NL load forecast), or when anything was added,
  renamed or retyped. To retire a field on purpose, bump CURRENT_SCHEMA_VERSION.
  Four slots were lost to ENTSO-E gaps before this (2026-09-20, 11-17, 12-26, 2027-01-01).

Member drift (a location new to, or swapped in, one feed; a mere dropout is a gap):
  A member-mapped feed keys its `data` block by location name. When one
  member's fetch exhausts its retries it drops out of the payload, which the
  shape signature reports as a within-feed change indistinguishable from a real
  break. Two gates separate them, and BOTH are required:

    1. the feed is declared in MEMBER_MAPPED_FEEDS — a field-keyed `data` block
       (grid_imbalance, market_history) is not a member catalog, and a key
       vanishing from one IS the break this tripwire exists to catch;
    2. `classify_data_member_drift()` finds the diff is purely a member-set
       change, with every member on both sides sharing one shape.

  Narrower than declaring the feed volatile (which ignores the hash outright),
  so a member gaining a field still fails. CRITICAL_FEEDS
  are exempt and always enforce. Added 2026-08-14 after a single dropped buurt
  location blocked the publish of 18 healthy feeds.
  NESTED_SERIES_FEEDS (`ned_production`, `border_capacity`) get the same verdict one level down, where
  the members are whole series: `classify_nested_series_drift()`.

Volatile feeds (within-feed data-driven churn):
  Some feeds legitimately change their within-feed shape day-to-day because
  their data block is keyed by a set that varies (e.g. cross_border_flows'
  per-hour border keys, calendar_features' upcoming_holidays list, the RIVM
  station set). These warn instead of failing. Membership is VOLATILE_SHAPE_FEEDS, by
  hand. Until 2027-01-02 recent hash history added feeds by itself; see main().

Usage:
    python scripts/detect_schema_drift.py
    python scripts/detect_schema_drift.py --warn-only        # never fail
    python scripts/detect_schema_drift.py --previous-ref HEAD~7
    python scripts/detect_schema_drift.py --sidecar data/_shape_signatures.json

Designed to be invoked from `.github/workflows/collect-data.yml` after the
publish step, so the previous commit is the most recent successful daily
publish (HEAD~1 typically).

File: scripts/detect_schema_drift.py
Created: 2026-06-07
"""

from __future__ import annotations

import argparse
import json
import os
import subprocess
import sys
from pathlib import Path
from typing import Any, Dict, Optional

# Ensure utils/ is importable when invoked from repo root
REPO_ROOT = Path(__file__).resolve().parent.parent
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from utils.known_shapes import (  # noqa: E402
    KNOWN_SHAPES_FILENAME,
    advance,
    baseline_feeds,
    compare,
    essential_missing,
)
from utils.shape_signature import (  # noqa: E402
    classify_data_member_drift,
    classify_nested_series_drift,
    diff_signatures,
    prune_diagnostic_keys,
    DIAGNOSTIC_ENVELOPE_KEYS,
)

# Feeds whose disappearance from the publish set is operationally
# critical — silent retirement is the threat security audit M2 flagged.
# When any of these appear in `feeds_removed`, we upgrade the catalog-
# drift summary to ::error:: even in catalog-only path (the within-feed
# fail-mode trip is unaffected). Keep this curated; flooding the set
# would re-introduce false positives on transient collector blips.
CRITICAL_FEEDS = frozenset({
    'energy_price_forecast.json',     # combined entsoe + energy_zero — Augur primary input
    'load_forecast.json',
    # generation_forecast.json left 2027-01-02: only the two feeds with an ESSENTIAL_PATHS
    # entry stop a publish (Jeroen). Its absence was already 'info' in data_quality.py.
    # weather_forecast_multi_location.json left 2026-12-28 (#72, #46, Jeroen): it is
    # in PRESENT_EMPTY_GRACE_FEEDS, and being critical here undid that grace, so one
    # failed weather feed blocked every feed. Absent, or short of
    # locations, it now warns; the third empty run in a row still blocks (the grace ends).
    # Do not list a graced feed here: tests/unit/test_detect_schema_drift_script.py.
})

# Feeds whose within-feed shape is OPERATIONALLY VOLATILE — their data
# block is keyed by a set that legitimately varies day-to-day, so the
# shape signature churns without any schema change. For these, within-feed
# drift is downgraded to ::warning:: instead of exit 1 (the same reasoning
# as the catalog-vs-shape split, applied one level deeper — see module
# docstring). This is the structural analogue of CRITICAL_FEEDS.
#
# This list is the only way in: recent history no longer adds feeds (see main()).
#
#   air_quality_buurt.json: luchtmeetnet maps each requested location to
#   the NEAREST ONLINE RIVM station and includes only the pollutants that
#   station reported. Both the station set and per-station pollutant set
#   are data, not schema — encoded as dict keys, so the hash flips when a
#   station goes offline and returns (the 2026-06-13 false-positive CI
#   failure). Genuine schema changes here are unversioned-but-tolerated;
#   acceptable since this feed is not an Augur primary input.
#
#   cross_border_flows.json: the per-hour `data.flows` map only contains a
#   border key (e.g. NL->GB) for hours where that interconnector reported a
#   flow. The border SET is data, not schema. NOTE the original mechanism
#   here — "the signature samples one representative hour, so a border absent
#   in the sampled hour drops from the shape" (the 2026-06-14 false positive:
#   NL->GB missing) — no longer applies: since 2026-08-23 the timestamp-map
#   value_shape is the MERGE of every hour, so a border reporting in ANY hour
#   of the day survives. What remains volatile is the cross-DAY border set: a
#   border that reports on no hour at all one day and returns the next still
#   flips the hash, which is data-driven churn and still warrants the warn.
#
#   calendar_features.json: metadata.upcoming_holidays is an empty list on
#   most days (shape `value_shape: null`) and becomes a list-of-dicts the
#   moment a holiday enters the lookahead window (the other half of the
#   2026-06-14 false positive). Empty<->populated is data, not schema.
#
#   market_proxies.json: each quote carries the keys its source happened to give; the
#   shape differed from the fullest known on 68 of 87 publishes (2026-10-01 on). It was
#   in practice always volatile, through the history rule removed on 2027-01-02.
#
# ACCEPTED RISK: a feed listed here has its within-feed shape hash IGNORED
# for fail purposes. A genuine *structural* schema change to that feed (e.g.
# its `data` block changing from a per-location dict to a list, or a new
# top-level envelope key) will warn but NEVER fail CI — the tripwire is
# permanently blind to it. This is consciously accepted for secondary,
# non-Augur feeds whose key set is data-driven. Do NOT add a feed that any
# downstream consumer relies on for structural stability; for those, a real
# shape change must go through a CURRENT_SCHEMA_VERSION bump + migration.
#
# Keep this curated and narrow — broadening it blinds the tripwire to real
# shape breaks. Stable buurt feeds (solar_forecast_buurt, weather_forecast_
# buurt) are keyed by fixed configured coords and must NOT be added.
VOLATILE_SHAPE_FEEDS = frozenset({
    'air_quality_buurt.json',
    'cross_border_flows.json',
    'calendar_features.json',
    'market_proxies.json',
})

# Feeds whose `data` block is keyed by MEMBER NAME (a location), so that a
# vanished key is a per-member fetch failure rather than a schema change. Only
# these are eligible for the member-drift downgrade — see
# `classify_data_member_drift`, which is deliberately not self-gating.
#
# This set exists because "the data dict is keyed by something" is NOT enough.
# Most published feeds have a plain-dict `data` block, and several key
# it by FIELD name, where a vanished key is exactly the unversioned break this
# tripwire exists to catch:
#
#   grid_imbalance.json  {balance_delta, direction, imbalance_price}
#   market_history.json  {carbon_eua, gas_ttf}
#   ned_production.json  {solar, wind_onshore, wind_offshore}
#   wind_forecast.json   {entsoe_wind_generation, offshore_wind}
#
# A LOSS in any feed is a gap and never reaches this rule (2027-01-02). The registry now
# decides only whether a member may be ADDED, or swapped, without a version bump.
#
# air_quality_buurt.json is deliberately ABSENT despite being location-keyed:
# luchtmeetnet varies the per-station pollutant set, so its members are not
# homogeneous and it is already handled by the declared VOLATILE_SHAPE_FEEDS.
#
# The zone-keyed ENTSO-E feeds are not registered: their losses are gaps, and a new zone
# is a change of ours.
MEMBER_MAPPED_FEEDS = frozenset({
    # The exception to "per-location records": keyed by energy type, but every type
    # has the same three fields and the feed is not critical, so a failed type must
    # not cost the other feeds their publish.
    'ned_forecast_extended.json',
    'weather_forecast_buurt.json',
    'solar_forecast_buurt.json',
    'demand_weather_forecast.json',
    'solar_forecast.json',
    'weather_forecast_multi_location.json',
})

# Feeds whose members are whole series one level down, with the series names they may
# hold. One missing series warns, never blocks (Jeroen, 2026-12-28): NED lost one or
# more in 12 spells over 150 runs. A loss is a gap anyway now; this covers a series added.
# border_capacity (#112) keeps all ten directions in place, so only a section can go missing.
NESTED_SERIES_FEEDS = {
    'ned_production.json': frozenset({'forecast', 'actual'}),
    'border_capacity.json': frozenset({'day_ahead', 'week_ahead'}),
}

assert not set(NESTED_SERIES_FEEDS) & (
    VOLATILE_SHAPE_FEEDS | CRITICAL_FEEDS | MEMBER_MAPPED_FEEDS), (
    "A nested-series feed cannot also be volatile, critical or member-mapped")

# A feed cannot be both critical (its removal fails CI) and volatile (its
# within-feed shape change is ignored) — those are contradictory signals.
# Enforce the invariant at import time so a future edit to either set can't
# silently violate it.
assert CRITICAL_FEEDS.isdisjoint(VOLATILE_SHAPE_FEEDS), (
    "A feed cannot be both critical and volatile — overlap: "
    f"{sorted(CRITICAL_FEEDS & VOLATILE_SHAPE_FEEDS)}"
)

# Member-mapped and volatile are likewise contradictory: the point of declaring
# a feed member-mapped is that its member-set churn is classified PRECISELY, so
# anything the precise rule rejects must still fail. Declaring it volatile too
# would ignore its hash outright and undo that.
assert MEMBER_MAPPED_FEEDS.isdisjoint(VOLATILE_SHAPE_FEEDS), (
    "A feed cannot be both member-mapped and volatile — overlap: "
    f"{sorted(MEMBER_MAPPED_FEEDS & VOLATILE_SHAPE_FEEDS)}"
)


def _load_current_sidecar(path: Path) -> Dict[str, Any]:
    if not path.is_file():
        print(f"::error::Sidecar file not found: {path}", file=sys.stderr)
        print(
            "Did data_fetcher.py run successfully and write "
            "data/_shape_signatures.json?",
            file=sys.stderr,
        )
        sys.exit(2)
    with open(path, "r", encoding="utf-8") as f:
        return json.load(f)


def _load_previous_sidecar(
    repo_path: Path,
    ref: str,
) -> Optional[Dict[str, Any]]:
    """
    Read the previous commit's `data/_shape_signatures.json` via git.

    Returns:
        Parsed dict, or None when the file doesn't exist at that ref
        (the first run after deploying this tripwire — initialise state).
    """
    relative = repo_path.relative_to(REPO_ROOT).as_posix()
    cmd = ["git", "show", f"{ref}:{relative}"]
    try:
        result = subprocess.run(
            cmd, capture_output=True, text=True, check=False, cwd=REPO_ROOT
        )
    except FileNotFoundError:
        print("::error::git not on PATH — cannot diff against previous commit",
              file=sys.stderr)
        sys.exit(2)
    if result.returncode != 0:
        # Most likely: file didn't exist at that ref → first run.
        stderr = (result.stderr or "").lower()
        if "exists on disk, but not in" in stderr or "does not exist" in stderr \
                or "fatal: path" in stderr:
            return None
        # Some other git failure
        print(
            f"::warning::git show {ref}:{relative} failed (exit {result.returncode}): "
            f"{result.stderr.strip()}",
            file=sys.stderr,
        )
        return None
    try:
        return json.loads(result.stdout)
    except json.JSONDecodeError as exc:
        print(f"::warning::Previous sidecar at {ref} is not valid JSON: {exc}",
              file=sys.stderr)
        return None


def _emit_summary(report: Dict[str, Any], current_path: Path,
                  effective_volatile: frozenset = frozenset(),
                  member_drift_feeds: frozenset = frozenset(),
                  gap_feeds: frozenset = frozenset()) -> None:
    """Human-readable summary for the Actions run log."""
    print(f"Schema-drift report (current sidecar: {current_path})")
    print(f"  previous schema_version: {report['previous_schema_version']!r}")
    print(f"  current  schema_version: {report['current_schema_version']!r}")
    print(f"  schema_version_changed:  {report['schema_version_changed']}")
    print(f"  feeds added:    {report['feeds_added'] or '(none)'}")
    print(f"  feeds removed:  {report['feeds_removed'] or '(none)'}")
    print(f"  feeds unchanged: {len(report['feeds_unchanged'])}")
    # Named here, not only in the ::notice::. These feeds ARE inside the
    # unchanged count above, and a count that silently absorbs them is the
    # thing the other classes get a [tag] to avoid — the summary block is
    # what reconciles with the ::error:: count, so an excused feed that
    # appears in no line of it is a silent swallow whatever the notice says.
    diagnostic_only = report.get("feeds_diagnostic_only") or []
    if diagnostic_only:
        print(f"    of which [diagnostic-only]: {', '.join(diagnostic_only)}")
    if report["feeds_changed"]:
        print("  feeds CHANGED:")
        for c in report["feeds_changed"]:
            # Mark volatile feeds so the CHANGED list reconciles with the
            # downstream ::error:: count (which excludes volatile feeds).
            if c["feed"] in gap_feeds:
                tag = " [gap]"
            elif c["feed"] in member_drift_feeds:
                tag = " [member-drift]"
            elif c["feed"] in effective_volatile:
                tag = " [volatile]"
            else:
                tag = ""
            print(
                f"    - {c['feed']}{tag}: "
                f"{c['previous_hash']} -> {c['current_hash']}"
            )
            if c.get("sources_diff"):
                sd = c["sources_diff"]
                if sd["added"]:
                    print(f"        + collectors: {sd['added']}")
                if sd["removed"]:
                    print(f"        - collectors: {sd['removed']}")
    else:
        print("  feeds CHANGED:  (none)")


def _set_output(name: str, value: str) -> None:
    """Write a step output when running under Actions; a no-op locally."""
    path = os.environ.get("GITHUB_OUTPUT")
    if not path:
        return
    try:
        with open(path, "a", encoding="utf-8") as fh:
            # Line-based format: a newline in an upstream field name must not
            # inject a second output or corrupt the file.
            fh.write(f"{name}={' '.join(value.splitlines())}\n")
    except OSError as exc:
        print(f"::warning::could not write step output {name}: {exc}")


def _partition_diagnostic_only(feeds_changed, previous, current):
    """Split changed feeds into ``(diagnostic_only, remaining)``.

    A feed lands in ``diagnostic_only`` when its two shape signatures are
    IDENTICAL once `DIAGNOSTIC_ENVELOPE_KEYS` are pruned at every depth — i.e.
    the entire diff is `metadata.collector_quality_issues` arriving on a
    degraded run, or leaving again on the next healthy one. That key is
    attached by `BaseCollector.collect()` only when the run raised an issue, so
    its presence is a property of the RUN. It is a published key (v2.4, on
    `grid_imbalance`) and `utils/data_quality.py` reads it — but the changelog
    declares it **optional** ("may carry"), which is what makes it unusable as
    a structural invariant. A feed cannot be failed for describing its own
    degradation.

    This is not a downgrade like the two partitions below it, and the
    difference matters:

      - Volatility and member drift say "this IS drift, but an operational
        kind" and warn. They exclude `CRITICAL_FEEDS`, because on
        the feeds Augur depends on a wrong heuristic turns a hard failure into
        a warning nobody reads.
      - This says the diff is not drift AT ALL, so there is nothing to
        downgrade and no ``protected`` parameter. It applies to critical feeds
        too. Exempting them would mean a critical feed's shape contract
        includes a key that is absent from every healthy publish, which is not
        a contract anyone can consume.

    Anything else in the diff survives the prune and is enforced normally: the
    2026-09-20 `load_forecast` failure (#79) had a real field loss underneath
    the diagnostic key, which this partition does not excuse, by design. The
    prune buys a legible diff, not a pass.

    A feed missing its `shape_signature` on either side (an older sidecar than
    the field) is left in ``remaining`` — unprunable means unexcused.

    The exemption also requires that a diagnostic key was actually PRESENT on
    one of the two sides. Pruned-equality alone is too weak a test: in
    production a hash is derived from its signature, so two equal signatures
    have equal hashes and never reach `feeds_changed` at all — which means
    "signatures equal, hashes differ" can only arise from a sidecar whose hash
    and signature disagree. Excusing that would excuse a corrupt or
    hand-written sidecar as diagnostic churn. Caught by the existing
    end-to-end tests, whose fixtures are exactly that shape.
    """
    prev_feeds = (previous.get("feeds") or {}) if isinstance(previous, dict) else {}
    curr_feeds = (current.get("feeds") or {}) if isinstance(current, dict) else {}
    diagnostic_only, remaining = [], []
    for c in feeds_changed:
        name = c["feed"]
        prev_sig = (prev_feeds.get(name) or {}).get("shape_signature")
        curr_sig = (curr_feeds.get(name) or {}).get("shape_signature")
        if prev_sig is None or curr_sig is None:
            remaining.append(c)
            continue
        pruned_prev = prune_diagnostic_keys(prev_sig)
        pruned_curr = prune_diagnostic_keys(curr_sig)
        # `prune_diagnostic_keys` returns its ARGUMENT when it removed nothing,
        # so identity on both sides means neither signature carried a
        # diagnostic key and there is nothing for this partition to excuse.
        carried_key = pruned_prev is not prev_sig or pruned_curr is not curr_sig
        if carried_key and pruned_prev == pruned_curr:
            diagnostic_only.append(c)
        else:
            remaining.append(c)
    return diagnostic_only, remaining


def _partition_within_feed_drift(feeds_changed, volatile_feeds=VOLATILE_SHAPE_FEEDS):
    """Split changed feeds into ``(volatile, enforced)`` by membership in
    ``volatile_feeds``.

    Volatile feeds (VOLATILE_SHAPE_FEEDS) warn but never fail; everything
    else is an enforced shape diff that must be versioned. Extracted as a
    pure helper so the split — including the multi-feed case — is unit-
    testable with an arbitrary feed set, independent of the git/subprocess
    harness in main().
    """
    volatile = [c for c in feeds_changed if c["feed"] in volatile_feeds]
    enforced = [c for c in feeds_changed if c["feed"] not in volatile_feeds]
    return volatile, enforced


MAX_NAMED = 6   # paths named per feed in a warning or error


def _partition_gaps(feeds_changed, previous, current):
    """Split changed feeds into ``(gaps, essential, remaining)``.

    A gap only LACKS something of the known shape: it warns, on critical feeds too
    (Jeroen, 2027-01-02). It fails (`essential`) only when an ESSENTIAL_PATHS entry is
    gone, whatever else changed. Anything added or retyped is `remaining`, with the
    ``breaks`` named. Declared-volatile feeds are left to their own rule.
    """
    gaps, essential, remaining = [], [], []
    for c in feeds_changed:
        name = c["feed"]
        known, now = (((side.get("feeds") or {}).get(name) or {}).get("shape_signature")
                      for side in (previous, current))
        if name in VOLATILE_SHAPE_FEEDS or known is None or now is None:
            remaining.append(c)
            continue
        verdict = compare(known, now)
        lost = essential_missing(name, verdict["missing"])
        entry = {**c, "missing": verdict["missing"], "breaks": verdict["breaks"]}
        if lost:
            essential.append({**entry, "essential": lost})
        elif verdict["missing"] and not verdict["breaks"]:
            gaps.append(entry)
        else:
            remaining.append(entry)
    return gaps, essential, remaining


def _partition_member_drift(
    feeds_changed,
    previous: Dict[str, Any],
    current: Dict[str, Any],
    protected: frozenset = CRITICAL_FEEDS,
    eligible: frozenset = MEMBER_MAPPED_FEEDS,
):
    """Split changed feeds into ``(member_drift, enforced)``.

    A feed lands in ``member_drift`` only when it is DECLARED member-mapped
    (`eligible`) and the only structural difference is which members its `data`
    block contains — a location that dropped out of (or recovered into) the
    payload, with every member on both sides sharing one shape. See
    `classify_data_member_drift()`.

    The `eligible` gate is what keeps this from applying to field-keyed feeds,
    where a vanished `data` key is a real schema break. `classify_data_member_
    drift` cannot make that call on structure alone and does not try.

    ``protected`` feeds are never downgraded, so a member added to one still fails
    (one lost is a gap, and never gets here).

    Each downgraded entry carries a ``member_drift`` key with the added /
    removed / retained member names, so the warning can name what moved.
    """
    prev_feeds = (previous.get("feeds") or {}) if isinstance(previous, dict) else {}
    curr_feeds = (current.get("feeds") or {}) if isinstance(current, dict) else {}
    member_drift, enforced = [], []
    for c in feeds_changed:
        name = c["feed"]
        signatures = ((prev_feeds.get(name) or {}).get("shape_signature"),
                      (curr_feeds.get(name) or {}).get("shape_signature"))
        if name in protected:
            verdict = None
        elif name in NESTED_SERIES_FEEDS:
            verdict = classify_nested_series_drift(*signatures, NESTED_SERIES_FEEDS[name])
        elif name in eligible:
            verdict = classify_data_member_drift(*signatures)
        else:
            verdict = None
        if verdict is None:
            enforced.append(c)
        else:
            member_drift.append({**c, "member_drift": verdict})
    return member_drift, enforced


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--sidecar",
        default="data/_shape_signatures.json",
        help="Path to the current sidecar file (relative to repo root)",
    )
    parser.add_argument(
        "--previous-ref",
        default="HEAD~1",
        help="Git ref of the previous sidecar to compare against (default HEAD~1)",
    )
    parser.add_argument(
        "--warn-only",
        action="store_true",
        help="Print findings but always exit 0. Use during the bedding-in period "
             "before flipping to fail-mode.",
    )
    parser.add_argument(
        "--record",
        action="store_true",
        help="On a pass, write data/_known_shapes.json. For the collection runs only; "
             "a check by hand must not move the baseline.",
    )
    args = parser.parse_args()

    current_path = REPO_ROOT / args.sidecar
    current = _load_current_sidecar(current_path)
    previous = _load_previous_sidecar(current_path, args.previous_ref)

    if previous is None:
        print(
            f"::notice::No previous shape signatures at {args.previous_ref} — "
            "treating this as initialisation. No drift comparison performed.",
            file=sys.stderr,
        )
        # Still print a summary so the run log has context
        print(f"Schema-drift tripwire: initialising baseline at "
              f"schema_version={current.get('schema_version')!r}, "
              f"{len(current.get('feeds', {}))} feeds.")
        if args.record:
            current_path.with_name(KNOWN_SHAPES_FILENAME).write_text(json.dumps(
                advance(None, current, current, str(current.get("computed_at") or "")[:10],
                        VOLATILE_SHAPE_FEEDS), indent=1, sort_keys=True) + "\n", encoding="utf-8")
        return 0

    # Against the fullest shape each feed has had, not yesterday's: after a published
    # gap yesterday's is the smaller one, and the recovery would look like an addition.
    known_path = current_path.with_name(KNOWN_SHAPES_FILENAME)
    known = _load_previous_sidecar(known_path, args.previous_ref)
    previous = baseline_feeds(previous, known, current)
    report = diff_signatures(previous, current)
    day = str(current.get("computed_at") or "")[:10]

    def passed() -> int:
        if args.record:
            known_path.write_text(json.dumps(
                advance(known, previous, current, day, VOLATILE_SHAPE_FEEDS),
                indent=1, sort_keys=True) + "\n", encoding="utf-8")
        return 0

    # Diagnostic-key churn is not drift, so it is taken out of `feeds_changed`
    # BEFORE the clean-pass check below — a run whose only diff is a collector
    # reporting its own degradation has to be able to end clean, not merely be
    # downgraded further down. The feeds move into `feeds_unchanged` so the
    # three-way partition still accounts for every feed (the denominator is
    # load-bearing: see report_span_shortfall.py for the cost of losing it),
    # and are listed separately so this is a NOTICE in the run log rather than
    # a silent swallow.
    diagnostic_only, report["feeds_changed"] = _partition_diagnostic_only(
        report["feeds_changed"], previous, current
    )
    report["feeds_diagnostic_only"] = [c["feed"] for c in diagnostic_only]
    if diagnostic_only:
        report["feeds_unchanged"] = sorted(
            report["feeds_unchanged"] + report["feeds_diagnostic_only"]
        )
        print(
            f"::notice::{len(diagnostic_only)} feed(s) differ only by "
            f"{'/'.join(sorted(DIAGNOSTIC_ENVELOPE_KEYS))} — a collector "
            "reported its own degradation, which is not a schema change: "
            f"{', '.join(report['feeds_diagnostic_only'])}. Check the quality "
            "report for what it said."
        )

    # No change → clean pass
    if not report["feeds_changed"] and not report["feeds_added"] \
            and not report["feeds_removed"]:
        _emit_summary(report, current_path)
        print("::notice::No schema drift detected.")
        return passed()

    gaps, essential, remaining_changed = _partition_gaps(
        report["feeds_changed"], previous, current
    )

    # Drift accompanied by a version bump → expected, properly versioned. Not a licence to
    # publish without the essentials: dropping one takes an edit of ESSENTIAL_PATHS.
    if report["schema_version_changed"]:
        _emit_summary(report, current_path)
        if essential and not args.warn_only:
            for c in essential:
                print(f"::error::{c['feed']}: essential {', '.join(c['essential'])} is missing, "
                      "version bump or not.")
            return 1
        print(
            f"::notice::Schema drift detected AND schema_version bumped "
            f"({report['previous_schema_version']} -> "
            f"{report['current_schema_version']}). This is a properly "
            "versioned change."
        )
        return passed()

    # Drift WITHOUT a version bump. Split by class:
    #   - feeds_changed (within-feed shape diff) → the failure mode this
    #     tripwire catches.
    #   - feeds_added / feeds_removed only → operational catalog drift
    #     (transient collector recovery, retired collector). Surface as
    #     warning even in fail-mode — see "Catalog vs shape drift" in
    #     the module docstring.

    # Catalog-drift summary message — assembled once so we can surface
    # it both in catalog-only mode AND alongside a within-feed
    # alert (opus M4: warn-only with both kinds of drift was losing
    # this summary entirely).
    added = report["feeds_added"]
    removed = report["feeds_removed"]
    critical_removed = sorted(set(removed) & CRITICAL_FEEDS)
    catalog_msg: Optional[str] = None
    if added or removed:
        parts = []
        if added:
            parts.append(f"{len(added)} added ({', '.join(added)})")
        if removed:
            parts.append(f"{len(removed)} removed ({', '.join(removed)})")
        catalog_msg = (
            f"Catalog drift: {'; '.join(parts)}. No within-feed shape "
            "change required for catalog drift — treated as operational "
            "(transient collector recovery / retirement)."
        )

    # Only declared feeds are volatile. Until 2027-01-02 a feed whose hash had varied in
    # recent history was added here by itself; now that gaps publish, that would have
    # let real breaks through in every feed that had one. Replay over the 213 publishes
    # to 2027-01-01: from 2026-06-11 gaps explain all it excused but one addition (generation_mix, 10-15).
    effective_volatile = VOLATILE_SHAPE_FEEDS

    # Gaps first, then member drift, then volatility. All downgrade to a
    # warning, but member drift is the narrower and more informative verdict —
    # it names what moved and still fails on anything else. Letting the blunt
    # rule win first would discard that signal.
    member_changed, remaining_changed = _partition_member_drift(
        remaining_changed, previous, current
    )
    # Partition what gaps and member drift did not explain: volatile feeds (data-driven
    # shape churn) warn but never fail; everything else is an enforced shape
    # diff that must be versioned.
    volatile_changed, enforced_changed = _partition_within_feed_drift(
        remaining_changed, effective_volatile
    )
    enforced_changed = essential + enforced_changed

    # Summary is emitted here, after classification, so each CHANGED line can
    # carry its [volatile] / [member-drift] / [gap] tag and the list reconciles with
    # the ::error:: count below.
    _emit_summary(report, current_path, effective_volatile,
                  frozenset(c["feed"] for c in member_changed),
                  frozenset(c["feed"] for c in gaps))

    for c in member_changed:
        md = c["member_drift"]
        parts = []
        if md["removed"]:
            parts.append(f"members dropped: {', '.join(md['removed'])}")
        if md["added"]:
            parts.append(f"members recovered: {', '.join(md['added'])}")
        print(
            f"::warning::{c['feed']}: {'; '.join(parts)} "
            f"({len(md['retained'])} retained, all structurally unchanged). "
            "Member-set change in the data block — treated as operational "
            "(a per-member fetch failure or recovery), not a schema change."
        )

    field_lines = []
    since = (known or {}).get("feeds") or {}
    for c in gaps:
        first = (since.get(c["feed"]) or {}).get("missing") or {}
        shown = [f"{m.removeprefix('data/')} (since {first.get(m, day)})"
                 for m in c["missing"][:MAX_NAMED]]
        more = len(c["missing"]) - len(shown)
        field_lines.append(f"{c['feed']}: missing {', '.join(shown)}"
                           + (f" and {more} more" if more else ""))
        print(f"::warning::{field_lines[-1]} — missing at the source, or dropped by our own code; published.")
    # The excuse must outlive the step log: the workflow files it as an issue
    # (end-to-end review, 2026-12-08). One line; GITHUB_OUTPUT is line-based.
    _set_output("field_drift", " | ".join(field_lines))

    if volatile_changed:
        names = ", ".join(c["feed"] for c in volatile_changed)
        print(
            f"::warning::Within-feed shape drift on {len(volatile_changed)} "
            f"volatile feed(s) ({names}) — data-driven shape churn (declared in "
            "VOLATILE_SHAPE_FEEDS), "
            "treated as operational, not a schema change."
        )

    if enforced_changed:
        changed_count = len(enforced_changed)
        msg = (
            f"Within-feed shape drift on {changed_count} feed(s) "
            f"without a schema_version bump (still "
            f"{report['current_schema_version']}). Either bump "
            "CURRENT_SCHEMA_VERSION + add a SCHEMA_CHANGELOG entry + "
            "a migration function, or revert the shape change."
        )
        if args.warn_only:
            print(f"::warning::{msg} (warn-only mode — not failing)")
            if catalog_msg:
                print(f"::warning::{catalog_msg}")
            if critical_removed:
                print(
                    f"::error::Critical feed(s) removed: {critical_removed}. "
                    "Investigate before next pipeline run."
                )
            return 0
        print(f"::error::{msg}")
        for c in enforced_changed:
            why = [f"essential {e} is missing" for e in c.get("essential", ())] + c.get("breaks", [])
            print(f"::error::{c['feed']}: {'; '.join(why[:MAX_NAMED]) or 'changed shape'}")
        if catalog_msg:
            print(f"::warning::{catalog_msg}")
        if critical_removed:
            print(
                f"::error::Critical feed(s) removed: {critical_removed}. "
                "Investigate before next pipeline run."
            )
        return 1

    # Reached when there is no enforced within-feed drift: catalog-only
    # drift (added/removed), volatile-only within-feed drift, or both.
    # catalog_msg is None when the only drift was volatile within-feed —
    # guard the print so we don't emit "::warning::None".
    # Critical-feed removal upgrades to ::error:: even though catalog
    # drift normally exits 0 (security audit M2).
    if catalog_msg:
        print(f"::warning::{catalog_msg}")
    if critical_removed:
        print(
            f"::error::Critical feed(s) removed: {critical_removed}. "
            "Catalog-drift normally exits 0, but a critical-feed loss is "
            "operationally severe enough to fail CI even without a "
            "schema_version bump."
        )
        return 1
    return passed()


if __name__ == "__main__":
    sys.exit(main())
