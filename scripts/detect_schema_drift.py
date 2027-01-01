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
      drift" below), OR only field drift (see "Field drift" below).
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
  key, which this rule does not excuse (field drift, below, now does: #79). Generalised from `classify_data_member_drift` on
  2026-09-21 (#45, hypothesis-log H7) after that failure measured the second
  shape flip the narrow version could not reach.

Member drift (a location dropping out of one feed):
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
  so a member gaining or losing a field still fails here (field drift, below,
  is the separate rule for that). Member drift is classified
  BEFORE volatility, and MEMBER_MAPPED_FEEDS are excluded from derived
  volatility, so the blunt rule cannot pre-empt the precise one. CRITICAL_FEEDS
  are exempt and always enforce. Added 2026-08-14 after a single dropped buurt
  location blocked the publish of 18 healthy feeds.
  NESTED_SERIES_FEEDS (`ned_production`, `border_capacity`) get the same verdict one level down, where
  the members are whole series: `classify_nested_series_drift()`.

Field drift (a member losing whole fields its sibling still carries, #79):
  ENTSO-E publishing no actual load for one zone drops actual-load fields from
  that zone only (2026-09-20 DE_LU: `load_actual` + `forecast_error`;
  2026-11-17 NL: `forecast_error`). `classify_member_field_drift()` warns when
  every changed member's records differ purely by removed (or restored) fields
  and an unchanged sibling still carries exactly the full shape. On
  CRITICAL_FEEDS it applies only per FIELD_DRIFT_CRITICAL_EXCEPTIONS
  (`load_forecast`'s actuals, and DE_LU's forecast). On PER_FIELD_DRIFT_FEEDS
  and on that critical feed another member need only carry the lost fields, not the full shape. The daily run mails
  field drift; the emergency workflow files a `field-drift` issue. Added 2026-12-08.

Volatile feeds (within-feed data-driven churn):
  Some feeds legitimately change their within-feed shape day-to-day because
  their data block is keyed by a set that varies (e.g. cross_border_flows'
  per-hour border keys, calendar_features' upcoming_holidays list, the RIVM
  station set). These warn instead of failing. Membership is the UNION of a
  hand-curated seed set (VOLATILE_SHAPE_FEEDS) and a history-derived set
  (`derive_volatile_feeds()`), the latter auto-classifying any feed that has
  wobbled in committed history without a version bump. The derivation makes
  the classification self-maintaining, so a recurring false positive stops
  paging without an allowlist edit.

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

from utils.shape_signature import (  # noqa: E402
    classify_data_member_drift,
    classify_member_field_drift,
    classify_nested_series_drift,
    diff_signatures,
    load_shape_observations,
    prune_diagnostic_keys,
    volatile_feeds_from_observations,
    DIAGNOSTIC_ENVELOPE_KEYS,
    OBSERVATIONS_FILENAME,
)

# The append-only learning record (#43), relative to the repo root. Written
# every run by data_fetcher; read here instead of the sidecar's git history so
# a run that FAILS this tripwire still teaches the volatility classifier.
OBSERVATIONS_PATH = os.path.join("data", OBSERVATIONS_FILENAME)

# Minimum number of PRIOR runs (excluding the one being judged) before the
# observation log is trusted over the git-history fallback. Guards against
# classifying a feed as churn-prone from a sample of one or two, which would
# downgrade a genuine break to a warning on thin history — a fresh clone, the
# first runs after this lands, or a truncated log.
MIN_PRIOR_OBSERVATIONS = 10

# Feeds whose disappearance from the publish set is operationally
# critical — silent retirement is the threat security audit M2 flagged.
# When any of these appear in `feeds_removed`, we upgrade the catalog-
# drift summary to ::error:: even in catalog-only path (the within-feed
# fail-mode trip is unaffected). Keep this curated; flooding the set
# would re-introduce false positives on transient collector blips.
CRITICAL_FEEDS = frozenset({
    'energy_price_forecast.json',     # combined entsoe + energy_zero — Augur primary input
    'load_forecast.json',
    'generation_forecast.json',
    # weather_forecast_multi_location.json left 2026-12-28 (#72, #46, Jeroen): it is
    # in PRESENT_EMPTY_GRACE_FEEDS, and being critical here undid that grace, so one
    # failed weather feed blocked every feed. Absent, or short of up to half its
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
# NOTE: this hand-curated set is no longer the primary mechanism. main()
# UNIONS it with `derive_volatile_feeds()`, which auto-classifies any feed
# that has wobbled in committed history without a version bump. So you do NOT
# need to add a feed here just because it had a recurring false positive —
# history handles that automatically. This set now serves three narrower
# purposes: (1) a documented record of the originally-diagnosed churn sources,
# (2) an explicit override, and (3) a fallback when history is thin (shallow
# clone, first runs after deploy). The entries below could be pruned once
# their volatility is well-established in history; they are kept as the
# documented baseline.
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
# Without this gate, `grid_imbalance` silently dropping `imbalance_price`
# downgraded to a warning and published — found by the /review-changes battery
# on the first draft of this change, reproduced end-to-end against the live
# sidecar. Keep the set to feeds whose members are genuinely interchangeable
# per-location records; when in doubt, leave a feed out and let it fail loudly.
#
# air_quality_buurt.json is deliberately ABSENT despite being location-keyed:
# luchtmeetnet varies the per-station pollutant set, so its members are not
# homogeneous and it is already handled by the declared VOLATILE_SHAPE_FEEDS.
#
# ZONE-KEYED ENTSO-E FEEDS — EVALUATED 2026-08-30, NONE REGISTERED (yet).
# The H6 review trigger fired ("immediately when a new per-member feed is
# added") when collectors/_entsoe_shared.py gave the four country-keyed
# ENTSO-E collectors per-zone delivery tracking. All five feeds they produce
# were checked with `classify_data_member_drift` against the live sidecar
# rather than assumed:
#
#   generation_mix.json       None. Zones are NOT homogeneous (BE carries
#                             nuclear and no hard coal, DE_LU the reverse), so
#                             the homogeneity gate correctly rejects it.
#   wind_forecast.json        None. `data` is keyed by collector name; the
#                             zone map is two levels down at
#                             data.entsoe_wind_generation.data.*.
#   load_forecast.json        Classifies cleanly, but is a CRITICAL_FEED and
#   generation_forecast.json  short-circuits in `_partition_member_drift`
#                             before eligibility is consulted — inert.
#   nordic_hydro.json         Classifies cleanly and is genuinely eligible:
#                             NO/SE are interchangeable weekly series. It is
#                             the one real candidate — and it is DEFERRED.
#
# Why nordic_hydro is deferred rather than registered. Declaring a feed here
# also removes it from `derive_volatile_feeds()` (see the subtraction in
# main()). Registration rescues only the diff where the member SET changes;
# `classify_data_member_drift` returns None when nothing was added or removed.
# The likelier drift on this feed is the arrival of
# `metadata.collector_quality_issues` while both zones are still present —
# which classifies None and hard-fails. Today that flip would fail ONCE, put a
# second hash in the observation log, and self-classify volatile thereafter.
# Registered, nordic_hydro could never enter the derived set, so the same flip
# would abort the whole publish every run, forever. It has exactly one shape
# hash across 97 observations, so the hazard is latent, not absent — which is
# precisely why it was missed on the first pass, when this same argument was
# correctly applied to generation_mix and not to nordic_hydro.
#
# PRECONDITION MET 2026-09-21: the exemption is generalised
# (`_partition_diagnostic_only` + the recursive `prune_diagnostic_keys`, which
# does walk nested envelopes — wind_forecast's ENTSO-E metadata sits INSIDE the
# data block and the old one-node prune could not reach it). The registration
# is now unblocked, and registering nordic_hydro is its natural acceptance
# test. Still NOT done here: it is H6's call and wants its own measurement,
# because declaring a feed also strips it from derive_volatile_feeds() and that
# trade has to be re-argued against the post-H7 behaviour, not the old one.
MEMBER_MAPPED_FEEDS = frozenset({
    # The exception to "per-location records": keyed by energy type, but every type
    # has the same three fields and the feed is not critical, so a failed type must
    # not cost the other feeds their publish. The collector publishes 3 of 4 types or
    # nothing (MIN_SERIES), because the member rule fails when under half survive.
    'ned_forecast_extended.json',
    'weather_forecast_buurt.json',
    'solar_forecast_buurt.json',
    'demand_weather_forecast.json',
    'solar_forecast.json',
    'weather_forecast_multi_location.json',
})

# Feeds whose members are whole series one level down, with the series names they may
# hold. One missing series warns, never blocks (Jeroen, 2026-12-28): NED lost one or
# more in 12 spells over 150 runs, and only derived volatility let the other feeds
# publish. Like PER_FIELD_DRIFT_FEEDS, not excluded from that volatility.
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


def derive_volatile_feeds(
    sidecar_relpath: str,
    ref: str = "HEAD",
    window: int = 60,
    repo_root: Path = REPO_ROOT,
    current_observed_at: Optional[str] = None,
) -> frozenset:
    """Classify feeds as shape-volatile from their committed shape history.

    Walks the last `window` commits of `sidecar_relpath` reachable from `ref`
    and records, per feed, the set of shape_hash values seen AT EACH
    schema_version. A feed is volatile if any single schema_version shows more
    than one distinct shape_hash — i.e. its shape changed without a version
    bump, the signature of data-driven churn. A versioned migration moves the
    schema_version too, so its hashes land under different versions and are
    NOT counted (that path is already a clean pass via schema_version_changed).

    This is the self-maintaining counterpart to the hand-curated
    VOLATILE_SHAPE_FEEDS: a feed that has ever wobbled in committed history is
    auto-classified, so a *recurring* data-driven false positive warns instead
    of failing CI with no allowlist edit. main() unions this with the declared
    set, which remains the explicit seed/override and the fallback when history
    is thin (shallow clone, first runs after deploy).

    SOURCE OF HISTORY (#43, 2026-08-08). Prefers the append-only observation
    log `data/_shape_observations.jsonl`, falling back to the sidecar's git
    history when the log is absent or too thin. The distinction is the whole
    point of #43: the sidecar is the tripwire's BASELINE and is committed only
    by a run that passed, so deriving from it means a feed that FAILS the gate
    is never learned from. `ned_production` and `wind_forecast` failed on
    2026-08-03 and were still unclassified five days later for exactly that
    reason. The observation log is written every run, pass or fail.

    The current run is EXCLUDED from its own evidence via `current_observed_at`
    (and CRITICAL_FEEDS are never derived-volatile at all — see main()). Both
    guards exist because `data_fetcher` appends the current record before this
    runs: without them a feed's first ever break supplies its own second hash
    and downgrades itself from ::error:: to ::warning::, which silently undoes
    the 2026-06-10 fail-mode flip. Evidence must be strictly prior.

    KNOWN LIMIT: history can only record variation that was recorded. A feed's
    very first unversioned deviation cannot be distinguished from a real break
    by history alone (it has one prior hash) — that case still relies on the
    declared set or a one-time human call. Derivation eliminates the RECURRING
    failures, which is the actual operational pain. This limit is deliberate:
    it is what makes a genuine first break still fail.

    Returns a frozenset of feed names. Any git/parse failure degrades to an
    empty set (caller falls back to the declared set).
    """
    observations = load_shape_observations(str(repo_root / OBSERVATIONS_PATH))
    if current_observed_at is not None:
        prior = [r for r in observations if r.get("observed_at") != current_observed_at]
    else:
        prior = observations
    # Threshold is on PRIOR runs, not total records, and is deliberately well
    # above 2. Classifying "this feed churns" off one or two prior samples is
    # weaker evidence than the git fallback would have used (which walks up to
    # `window` commits), and it errs in the unsafe direction — a wrong volatile
    # call downgrades a real break to a warning. Below the threshold, defer to
    # the git history path instead.
    if len(prior) >= MIN_PRIOR_OBSERVATIONS:
        return volatile_feeds_from_observations(
            observations, window=window, exclude_observed_at=current_observed_at
        )

    # Fallback: derive from the sidecar's git history. Still correct, just
    # blind to failing runs — this is the pre-#43 behaviour, kept for a thin
    # or missing log (shallow clone, first runs after deploy).
    # feed -> schema_version -> set(shape_hash)
    seen: Dict[str, Dict[Any, set]] = {}
    try:
        log = subprocess.run(
            ["git", "log", f"-n{window}", "--format=%H", ref,
             "--", sidecar_relpath],
            capture_output=True, text=True, check=False, cwd=repo_root,
        )
    except FileNotFoundError:
        return frozenset()
    if log.returncode != 0:
        return frozenset()
    for commit in (c for c in log.stdout.split() if c):
        show = subprocess.run(
            ["git", "show", f"{commit}:{sidecar_relpath}"],
            capture_output=True, text=True, check=False, cwd=repo_root,
        )
        if show.returncode != 0:
            continue
        try:
            payload = json.loads(show.stdout)
        except json.JSONDecodeError:
            continue
        version = payload.get("schema_version")
        for feed, info in (payload.get("feeds") or {}).items():
            if not isinstance(info, dict):
                continue
            h = info.get("shape_hash")
            if h is None:
                continue
            seen.setdefault(feed, {}).setdefault(version, set()).add(h)
    return frozenset(
        feed for feed, by_version in seen.items()
        if any(len(hashes) > 1 for hashes in by_version.values())
    )


def _emit_summary(report: Dict[str, Any], current_path: Path,
                  effective_volatile: frozenset = frozenset(),
                  member_drift_feeds: frozenset = frozenset(),
                  field_drift_feeds: frozenset = frozenset()) -> None:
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
            # Tag from the EFFECTIVE set (declared + derived), not the
            # declared one — otherwise an auto-classified feed prints
            # untagged while being treated as volatile, and the CHANGED
            # list stops reconciling with the ::error:: count, which is
            # the one thing this tag exists to do.
            # Precise verdicts first: they are classified before volatility,
            # and a feed can be both (ned_production on the real history).
            if c["feed"] in member_drift_feeds:
                tag = " [member-drift]"
            elif c["feed"] in field_drift_feeds:
                tag = " [field-drift]"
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
        kind" and warn. They exclude `CRITICAL_FEEDS` (field drift, too, but
        for FIELD_DRIFT_CRITICAL_EXCEPTIONS), because on
        the feeds Augur depends on a wrong heuristic turns a hard failure into
        a warning nobody reads.
      - This says the diff is not drift AT ALL, so there is nothing to
        downgrade and no ``protected`` parameter. It applies to critical feeds
        too. Exempting them would mean a critical feed's shape contract
        includes a key that is absent from every healthy publish, which is not
        a contract anyone can consume.

    Anything else in the diff survives the prune and is enforced normally: the
    2026-09-20 `load_forecast` failure (#79) had a real field loss underneath
    the diagnostic key, which this partition does not excuse, by design (field
    drift may, since #79). The prune buys a
    legible diff, not a pass.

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

    ``protected`` feeds are never downgraded, mirroring the CRITICAL_FEEDS
    carve-out in the derived-volatility path: on the feeds Augur depends on,
    a member vanishing is operationally severe enough to warrant the hard
    stop even though it is not, strictly, a schema change.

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


# The only CRITICAL_FEED field drift may downgrade, and the only fields it may
# excuse there (#79, decided 2026-12-08). Augur's production forecast reads just
# NL's `load_forecast` of this feed (augur ml/data/consolidate.py::parse_load_file) and never the actuals that upstream outages remove. The other
# critical feeds carry fields Augur does read, so they keep enforcing. Adding an
# entry needs the same downstream check.
#
# feed -> field -> the members that may lose it (None = any). DE_LU may also lose
# `load_forecast` (Jeroen, 2027-01-01): ENTSO-E had none for slot 2027-01-01 and every
# feed was blocked. Augur's nightly shadow arm EXP-054 (ml/shadow/update_wm.py) does
# read it, as past context, and warns on a gap. NL losing it still fails.
FIELD_DRIFT_CRITICAL_EXCEPTIONS = {
    'load_forecast.json': {
        'load_actual': None,
        'forecast_error': None,
        'load_forecast': frozenset({'DE_LU'}),
    },
}


# Feeds whose members carry different field sets by nature, so "a sibling with
# exactly the full shape" never exists. For these a lost field is excused when
# another member still carries that field (2026-12-26, decided by Jeroen
# 2026-12-27). A field only one member has (BE `nuclear_availability`), or one lost
# everywhere, still fails. NOT excluded from derived volatility (Jeroen, 2026-12-27): a
# blocked run never advances the baseline, so an exclusion would block every feed on
# every run until the data recovers. The price: with two hashes in the window (true
# from 2026-12-26 for up to 60 runs) such a break only warns.
PER_FIELD_DRIFT_FEEDS = frozenset({'generation_mix.json'})

assert PER_FIELD_DRIFT_FEEDS.isdisjoint(VOLATILE_SHAPE_FEEDS | CRITICAL_FEEDS), (
    "A per-field-drift feed cannot be volatile or critical — overlap: "
    f"{sorted(PER_FIELD_DRIFT_FEEDS & (VOLATILE_SHAPE_FEEDS | CRITICAL_FEEDS))}"
)


def _partition_field_drift(
    feeds_changed,
    previous,
    current,
    protected: frozenset = CRITICAL_FEEDS,
    exceptions: Dict[str, Dict[str, Any]] = FIELD_DRIFT_CRITICAL_EXCEPTIONS,
):
    """Split changed feeds into ``(field_drift, enforced)`` (#79).

    A feed lands in ``field_drift`` when some members lost (or regained) whole
    fields that an unchanged sibling member still carries in exactly that
    shape — see `classify_member_field_drift()`. Each entry carries a
    ``field_drift`` key naming the members and fields.

    PER_FIELD_DRIFT_FEEDS and the excepted critical feeds need only another member
    that carries each moved field.
    Otherwise no eligibility registry: the sibling-carries-it guard is what keeps a
    genuine field removal failing, since that takes the field from every member.
    A ``protected`` (critical) feed is excused only if it is in ``exceptions``
    AND every field that moved is one that entry allows for that member: the incidents that
    cost a publish (2026-09-20, 2026-11-17) were actuals leaving
    `load_forecast`, a critical feed, so excusing exactly that is the point.
    Every other critical feed or field still enforces, for the reason
    `_partition_member_drift` gives.

    On a non-critical feed any field may move, provided a sibling still
    carries it; so a field removed from SOME members (5 of 6 locations, say)
    is excused there, and only a removal from all of them fails.

    The observation log is not touched. It is written before this gate runs
    and records the raw hash either way, so the evidence derived volatility
    sees is the same as before; and derived volatility is never applied to a
    critical feed.
    """
    prev_feeds = (previous.get("feeds") or {}) if isinstance(previous, dict) else {}
    curr_feeds = (current.get("feeds") or {}) if isinstance(current, dict) else {}
    field_drift, enforced = [], []
    for c in feeds_changed:
        name = c["feed"]
        if name in protected and name not in exceptions:
            enforced.append(c)
            continue
        signatures = ((prev_feeds.get(name) or {}).get("shape_signature"),
                      (curr_feeds.get(name) or {}).get("shape_signature"))
        verdict = classify_member_field_drift(
            *signatures, per_field=name in PER_FIELD_DRIFT_FEEDS)
        if verdict is None and name in protected:
            # Once a bad day is the baseline, a partial recovery matches no sibling
            # in full, and would block every feed daily until the zone is whole.
            verdict = classify_member_field_drift(*signatures, per_field=True)
        if verdict is not None and name in protected:
            allowed = exceptions[name]
            if any(f not in allowed or (allowed[f] is not None and member not in allowed[f])
                   for member, change in verdict["members"].items()
                   for fields in change.values() for f in fields):
                verdict = None
        if verdict is None:
            enforced.append(c)
        else:
            field_drift.append({**c, "field_drift": verdict})
    return field_drift, enforced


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
        "--volatility-window",
        type=int,
        default=60,
        help="How many recent sidecar commits to scan when auto-deriving "
             "shape-volatile feeds from committed history (default 60). "
             "Set 0 to disable derivation and use only the declared set.",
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
        return 0

    report = diff_signatures(previous, current)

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
        return 0

    # Drift accompanied by a version bump → expected, properly versioned
    if report["schema_version_changed"]:
        _emit_summary(report, current_path)
        print(
            f"::notice::Schema drift detected AND schema_version bumped "
            f"({report['previous_schema_version']} -> "
            f"{report['current_schema_version']}). This is a properly "
            "versioned change."
        )
        return 0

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

    # Effective volatile set = declared (explicit seed/override + fallback)
    # UNION history-derived (feeds that have wobbled in committed history
    # without a version bump). The derived half makes the classification
    # self-maintaining: a recurring data-driven false positive warns instead
    # of failing CI without anyone editing the allowlist.
    derived_volatile = (
        derive_volatile_feeds(args.sidecar, args.previous_ref,
                              args.volatility_window,
                              current_observed_at=current.get("computed_at"))
        if args.volatility_window > 0 else frozenset()
    )
    # A CRITICAL_FEED is never auto-downgraded. Derivation is a heuristic over
    # observed churn, and on the feeds Augur depends on, a wrong heuristic turns
    # a hard failure into a warning nobody reads. Declaring one volatile stays
    # possible, but it must be a human edit to VOLATILE_SHAPE_FEEDS — which the
    # assert above already forbids, so in practice derivation never downgrades a
    # critical feed (field drift's narrow exception is separate: #79).
    # A MEMBER_MAPPED_FEED is never auto-downgraded to blunt volatility either.
    # Its member-set churn is exactly what the precise classifier below handles,
    # so letting derivation mark it volatile would ignore its shape hash
    # outright and blind the tripwire to the real breaks the precise rule is
    # meant to keep failing. This is not hypothetical: the single transient
    # dropout of 2026-08-14 put two hashes in the observation log for both buurt
    # feeds, and the very next run auto-classified them volatile — the outcome
    # VOLATILE_SHAPE_FEEDS' own comment says must never happen to them.
    derived_volatile = (
        frozenset(derived_volatile) - CRITICAL_FEEDS - MEMBER_MAPPED_FEEDS
    )
    effective_volatile = VOLATILE_SHAPE_FEEDS | derived_volatile
    auto_only = sorted(derived_volatile - VOLATILE_SHAPE_FEEDS)

    # Member drift is classified FIRST, before volatility. Both downgrade to a
    # warning, but member drift is the narrower and more informative verdict —
    # it names what moved and still fails on anything else. Letting the blunt
    # rule win first would discard that signal.
    member_changed, remaining_changed = _partition_member_drift(
        report["feeds_changed"], previous, current
    )
    # Field drift next, also before volatility and for the same reason: it is
    # narrower and names what moved. It runs on critical feeds too (#79).
    field_changed, remaining_changed = _partition_field_drift(
        remaining_changed, previous, current
    )

    # Partition what member and field drift did not explain: volatile feeds (data-driven
    # shape churn) warn but never fail; everything else is an enforced shape
    # diff that must be versioned.
    volatile_changed, enforced_changed = _partition_within_feed_drift(
        remaining_changed, effective_volatile
    )

    # Summary is emitted here, after classification, so each CHANGED line can
    # carry its [volatile] / [member-drift] / [field-drift] tag and the list reconciles with
    # the ::error:: count below.
    _emit_summary(report, current_path, effective_volatile,
                  frozenset(c["feed"] for c in member_changed),
                  frozenset(c["feed"] for c in field_changed))

    if auto_only:
        print(
            f"::notice::Auto-classified {len(auto_only)} feed(s) as shape-"
            f"volatile from committed history (warn, not fail): {auto_only}"
        )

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
    for c in field_changed:
        fd = c["field_drift"]
        parts = []
        for member, change in sorted(fd["members"].items()):
            for kind, fields in change.items():
                parts.append(f"{member} {kind} {', '.join(fields)}")
        if fd.get("carriers"):
            carried = "; ".join(f"{f} by {', '.join(who)}"
                                for f, who in sorted(fd["carriers"].items()))
            field_lines.append(f"{c['feed']}: {'; '.join(parts)} (still carried: {carried})")
        else:
            field_lines.append(
                f"{c['feed']}: {'; '.join(parts)} (still carried by "
                f"{', '.join(fd['intact'])})")
        print(
            f"::warning::{field_lines[-1]} — upstream published less for that "
            "member, not a schema change (#79)."
        )
    # The excuse must outlive the step log: the workflow files it as an issue
    # (end-to-end review, 2026-12-08). One line; GITHUB_OUTPUT is line-based.
    _set_output("field_drift", " | ".join(field_lines))

    if volatile_changed:
        names = ", ".join(c["feed"] for c in volatile_changed)
        print(
            f"::warning::Within-feed shape drift on {len(volatile_changed)} "
            f"volatile feed(s) ({names}) — data-driven shape churn (declared in "
            "VOLATILE_SHAPE_FEEDS or auto-derived from committed history), "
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
    return 0


if __name__ == "__main__":
    sys.exit(main())
