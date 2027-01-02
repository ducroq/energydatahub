"""
Shape Signature for Schema-Drift Detection
-------------------------------------------
Computes a deterministic shape fingerprint for published JSON feeds so a
diff between today's signatures and yesterday's (via git history) can flag
shape drift that wasn't accompanied by a `CURRENT_SCHEMA_VERSION` bump.

This is the structural complement to `utils/schema_registry.py`:
  - schema_registry says "this is the version" (author-declared).
  - shape_signature says "this is the actual shape we just published"
    (computed). CI compares the two over time so a quiet shape change
    can't ship without the version moving (issue #27, Layer A).

The signature is intentionally lossy at the leaf level: scalar VALUES
don't influence the signature, only their TYPES. We want stable
fingerprints day-over-day for unchanged shapes, even when the actual
prices, temperatures, etc. vary.

Timestamp maps are MERGED, not sampled (2026-08-23). The `value_shape` of a
`_kind: timestamp_map` node is the union of the shapes of ALL its records, so
a field present in ANY record contributes to the shape. Before this it was the
shape of ONE representative record — whichever `next(iter(...))` happened to
return — which made the fingerprint one record deep and order-dependent. On
2026-08-23 ENTSO-E published no actual load for DE_LU: its FIRST record lacked
`load_actual`/`forecast_error` while many later records carried them, the
signature read "fields removed", and the tripwire aborted the publish of all
20 feeds. `load_forecast` is in CRITICAL_FEEDS and so was exempt from every
downgrade path then, meaning its hash had to be stable on its own (since
2027-01-02 a loss publishes as a gap: utils/known_shapes.py). NL survived the
same run purely because its 00:00 record happened to be complete.

That run failed on TWO feeds, and the merge addresses only one of them.
`ned_production` drifted the same day because NED returned no `actual` block
at all — gone from every source, which is what a real removal looks like, so
it still drifts here by design, and publishes as a gap. Do not read this change as having fixed the whole incident.

Measured before landing: recomputing all 20 committed feeds under the merge
gives byte-identical hashes, so this needed no CURRENT_SCHEMA_VERSION bump,
no migration and no sidecar refresh. See `_merge_signatures` for the union
rules and `compute_shape_signature` for what is still deliberately sampled.

File: utils/shape_signature.py
Created: 2026-06-07
Author: Energy Data Hub Project
"""

from __future__ import annotations

import hashlib
import json
import re
from datetime import datetime
from functools import reduce
from typing import Any, Dict, FrozenSet, List, Optional, Union

# Loose date/timestamp detector. Matches ISO-8601 date-only keys
# ('2026-06-10') as well as date+time keys ('2026-06-10T13:00:00+02:00',
# '2026-06-10 13:00:00'). Keys that match this pattern collapse in the
# signature (we record their value-shape, not the timestamp itself) so the
# daily-rolling timestamps don't churn the fingerprint. Date-only support
# is required by `market_proxies.gas_ttf.history` and `market_history.*.data`
# which key rolling history windows by 'YYYY-MM-DD' — without the trailing
# `([T ].*|$)` branch, those would enumerate every day individually and
# the fingerprint would churn each time the window advanced.
_TS_PATTERN = re.compile(r'^\d{4}-\d{2}-\d{2}([T ].*|$)')


def _is_timestamp_key(k: Any) -> bool:
    return isinstance(k, str) and bool(_TS_PATTERN.match(k))


def compute_shape_signature(data: Any, _depth: int = 0) -> Union[Dict[str, Any], str]:
    """
    Recursive shape descriptor for any JSON-serialisable value.

    For dicts:
      - If keys are ALL timestamp-like → returned as `{"_kind": "timestamp_map",
        "value_shape": <MERGE of the shapes of ALL records>}`. This collapses
        two different kinds of churn at once: the day-over-day roll of the
        timestamp keys, and record-to-record completeness variance within a
        single day. A field present in ANY record survives into the shape, so
        the fingerprint changes only when the per-record value shape really
        changes. See `_merge_signatures` for the union rules.
      - Otherwise → returned as `{"_kind": "dict", "keys": {k: signature(v) for k, v in sorted}}`.

    For lists:
      - Empty → `{"_kind": "list", "value_shape": null}`
      - Non-empty → `{"_kind": "list", "value_shape": <signature of first element>}`

    For scalars: the type tag (`"bool"`, `"int"`, `"float"`, `"str"`, `"null"`).

    KNOWN DESIGN CONSTRAINT — mixed-key dicts lose churn-collapse:

      The timestamp-map collapse fires only when EVERY key matches the
      timestamp pattern. A dict mixing timestamp keys with one or two
      non-timestamp keys (e.g. `{'2026-01-01T...': {...}, 'metadata':
      {...}}`) falls through to the plain `_kind: "dict"` branch and
      records EVERY timestamp key individually. The hash then churns
      day-over-day for that feed even though the structure is stable.

      In practice this is fine because the published feeds use the
      canonical `{metadata, data}` envelope: `data` is a pure
      timestamp-keyed map (collapses), `metadata` is a plain key
      dict (stable). Any future feed that mixes shapes at the same
      nesting level will pay the daily-churn cost.

      Code-reviewer LOW finding on 7c0de64.

    KNOWN DESIGN CONSTRAINT — lists still sample their FIRST element:

      The list branch below returns the shape of `data[0]`, so a list whose
      elements disagree can report a shape change from element order alone —
      the same defect the timestamp-map branch had until 2026-08-23.

      Deliberately NOT fixed alongside it, on evidence rather than taste.
      Measured across all 20 published feeds at the time: 54 non-empty lists,
      ZERO with heterogeneous elements. There is no observed failure to fix,
      and a list union has not been measured against the committed baseline,
      so its hash impact is unknown where the timestamp-map union's is proven
      neutral. It would also not fix the one known list-driven false positive
      (`calendar_features.metadata.upcoming_holidays` flipping empty ↔
      populated), because that is a flip ACROSS days, not disagreement within
      one list — a within-call union does nothing for it.

      If a list case ever does bite, `_merge_signatures` applies unchanged:
      `reduce(_merge_signatures, (compute_shape_signature(el, _depth + 1)
      for el in data))`. Make it its own change, with its own baseline
      measurement.

    Args:
        data: Any JSON-serialisable value
        _depth: Internal recursion guard (default 0, cap 50)

    Returns:
        Dict or scalar tag describing the shape.
    """
    if _depth > 50:
        return "max_depth_exceeded"

    if data is None:
        return "null"
    if isinstance(data, bool):
        return "bool"
    if isinstance(data, int):
        return "int"
    if isinstance(data, float):
        return "float"
    if isinstance(data, str):
        return "str"

    if isinstance(data, dict):
        if not data:
            return {"_kind": "dict", "keys": {}}
        # Timestamp-keyed maps: collapse to ONE value-shape describing every
        # record — the MERGE of all of them, not a sampled representative.
        # `data` is non-empty here (the empty-dict branch returned above), so
        # `reduce` never sees an empty iterable.
        if all(_is_timestamp_key(k) for k in data.keys()):
            record_shapes = (
                compute_shape_signature(v, _depth + 1) for v in data.values()
            )
            return {
                "_kind": "timestamp_map",
                "value_shape": reduce(_merge_signatures, record_shapes),
            }
        return {
            "_kind": "dict",
            "keys": {
                k: compute_shape_signature(data[k], _depth + 1)
                for k in sorted(data.keys(), key=str)
            },
        }

    if isinstance(data, list):
        if not data:
            return {"_kind": "list", "value_shape": None}
        return {
            "_kind": "list",
            "value_shape": compute_shape_signature(data[0], _depth + 1),
        }

    # Fallback for any non-JSON-serialisable value
    return f"unknown:{type(data).__name__}"


def _is_dict_signature(sig: Any) -> bool:
    """True for a plain-dict shape node (not a collapsed timestamp map)."""
    return isinstance(sig, dict) and sig.get("_kind") == "dict"


# The node kinds `_merge_signatures` knows how to combine. Anything else is
# opaque to the merge and must never be routed back into it — see the
# recursion note in `_conflict_node`. Keep in step with the branches there.
_MERGEABLE_KINDS = frozenset({"dict", "timestamp_map", "list"})


def _is_conflict(sig: Any) -> bool:
    """True for a conflict node — records that disagree irreconcilably."""
    return isinstance(sig, dict) and sig.get("_kind") == "conflict"


def _conflict_node(a: Any, b: Any) -> Any:
    """Deterministic marker for two shape nodes that cannot be reconciled.

    FLATTENS nested conflicts, then NORMALISES the result to a canonical form:
    at most one member per `_kind`, with the absorption/widening rules of
    `_merge_signatures` applied inside the set too.

    Both steps exist for one reason: `_merge_signatures` has to be associative,
    or the fold over a timestamp map's records would depend on their order —
    the exact defect the merge was introduced to remove. Flattening alone is
    not enough. Two worked examples that fail without normalisation:

      int, float, str   Folding left first widens int+float to float, giving
                        conflict{float, str}; folding right first never widens
                        and gives conflict{int, float, str}. Collapsing int
                        into float INSIDE the set reconciles them.

      dictA, dictB, str Folding left merges the two dicts, giving
                        conflict{merged, str}; folding right gives
                        conflict{dictA, dictB, str}. Merging same-kind members
                        inside the set reconciles them.

    A set that normalises down to a single member is not a conflict at all and
    is returned as that bare shape — so `conflict{int, float}` becomes
    `"float"`, matching what merging the two directly would have produced.
    """
    shapes = set()
    for sig in (a, b):
        if _is_conflict(sig):
            shapes.update(sig["shapes"])
        else:
            shapes.add(json.dumps(sig, sort_keys=True))

    members = [json.loads(s) for s in shapes]

    # `null` carries no type information, so it never survives beside a
    # concrete shape — the same absorption `_merge_signatures` applies.
    #
    # Python `None` must be filtered here too, not just the `"null"` tag. A
    # `None` reaching `sorted(scalars)` below raises TypeError (None vs str),
    # and it gets here disguised: `json.dumps(None)` is the string `"null"`,
    # which `json.loads` turns back into `None`, sailing past a `!= "null"`
    # test. Unreachable from `_merge_signatures`, whose `None` absorption runs
    # before the conflict path — but that is an argument for the guard, not
    # against it, since it makes the two functions agree on what `None` means.
    members = [m for m in members if m != "null" and m is not None]
    if not members:
        return "null"

    # One member per structural kind: same-kind nodes are mergeable by
    # definition, so leaving them un-merged is what breaks associativity.
    #
    # ONLY the kinds `_merge_signatures` actually dispatches on may be grouped.
    # Grouping an unrecognised kind would hand it straight back to
    # `_merge_signatures`, which has no branch for it and returns
    # `_conflict_node(a, b)` — the same two nodes, unbounded mutual recursion,
    # RecursionError in a run nobody is watching. Unknown kinds are therefore
    # kept as opaque distinct members instead. They are already deduplicated,
    # having come from a set of canonical encodings.
    by_kind: Dict[str, List[Any]] = {}
    opaque: List[Any] = []
    scalars = set()
    for member in members:
        if isinstance(member, dict):
            if member.get("_kind") in _MERGEABLE_KINDS:
                by_kind.setdefault(member["_kind"], []).append(member)
            else:
                opaque.append(member)
        else:
            scalars.add(member)

    if "int" in scalars and "float" in scalars:
        scalars.discard("int")

    normalised = [reduce(_merge_signatures, group) for group in by_kind.values()]
    normalised.extend(opaque)
    normalised.extend(sorted(scalars))

    if len(normalised) == 1:
        return normalised[0]
    return {
        "_kind": "conflict",
        "shapes": sorted(json.dumps(m, sort_keys=True) for m in normalised),
    }


def _merge_signatures(a: Any, b: Any) -> Any:
    """Union two shape nodes into one that describes both.

    Operates only on the OUTPUT of `compute_shape_signature`, never on raw
    data, so it needs no depth guard of its own — its inputs are already
    capped at depth 50 by the caller, which bounds this recursion too.

    Pure: builds new nodes, never mutates `a` or `b`. Commutative and
    associative, so the fold order over a timestamp map's records cannot
    change the result (see `_conflict_node` for the one case where that
    property has to be engineered rather than falling out).

    Absorption and widening rules, and why each exists:

      `None` + x -> x   `None` is an EMPTY LIST's value_shape. A record with
                        `alerts: []` next to one with `alerts: ['x']` should
                        describe the populated shape, not erase it.

      "null" + x -> x   A JSON null carries no type information.
                        `calendar_features.data[*].holiday_name_nl` is null on
                        ordinary days and a str on holidays; absorbing keeps
                        the informative shape rather than the empty one.

      int + float       -> "float". JSON has a single number type, so whether
                        a value serialises as `0` or `0.0` is representation,
                        not schema. Without widening, one integral value in an
                        otherwise-float series would read as a conflict and
                        churn the hash day to day. Note this widens only
                        WITHIN one map: an all-int map and an all-float map are
                        still different shapes, so a genuine type flip drifts.

      bool is NOT       `bool` is checked before `int` in the type ladder and
      widened           is a distinct JSON type; a field that is sometimes
                        boolean and sometimes numeric is a real disagreement.

    Anything else irreconcilable (dict vs scalar, list vs dict, differing
    `_kind`) becomes a conflict node, which CHANGES the hash and therefore
    fails the tripwire loudly. The alternative — first-wins — was rejected
    twice over: it is not commutative, so it reintroduces the very
    order-dependence this merge exists to remove, and it hides a genuine
    record-level disagreement instead of surfacing it. "When in doubt, leave a
    feed out and let it fail loudly" (scripts/detect_schema_drift.py).

    WHAT THE UNION NO LONGER CATCHES — the exact boundary of the tolerance:

      "Present in ANY record" means a field surviving in even ONE record of a
      map still counts as present. A field removed from 191 of 192 records
      hashes identically to one present in all 192. Sampling could catch that,
      but only by luck — if the sampled record happened to be one of the
      sparse ones, which is the same coin-flip that failed the publish on
      2026-08-23.

      This is a deliberate inversion, not an oversight. A genuine schema
      removal takes the field out of EVERY record and still drifts; what is
      now invisible here is intra-day completeness, which belongs to the FMEA
      gate in `utils/data_quality.py`, not to a structural fingerprint. The
      tripwire's job is "did the shape change", not "is the data complete" —
      conflating them is what made a partial upstream outage look identical to
      a schema break.

      Note this applies ONLY inside timestamp maps. A field vanishing from a
      plain dict — `grid_imbalance`'s field-keyed `data`, or any `metadata`
      block — is untouched by the merge and drifts exactly as it always did.
    """
    # ORDER MATTERS. Absorption and the depth sentinel must be settled BEFORE
    # the conflict path, or the merge stops being associative: folding
    # ("null", "int", "str") left-first absorbs the null and yields
    # conflict{int, str}, while folding right-first would carry the null into
    # the conflict set. Caught by TestMergeSignatures::test_associative.
    if a == b:
        return a
    if a is None:
        return b
    if b is None:
        return a
    if a == "null":
        return b
    if b == "null":
        return a
    if a == "max_depth_exceeded" or b == "max_depth_exceeded":
        return "max_depth_exceeded"
    if _is_conflict(a) or _is_conflict(b):
        return _conflict_node(a, b)

    if isinstance(a, dict) and isinstance(b, dict):
        kind = a.get("_kind")
        if kind != b.get("_kind"):
            return _conflict_node(a, b)
        if kind == "dict":
            a_keys, b_keys = a["keys"], b["keys"]
            merged = {}
            # `key=str` mirrors compute_shape_signature's own sort. JSON object
            # keys are always strings so a mixed-type key set cannot arise from
            # a decoded payload, but the two sorts must not disagree.
            for key in sorted(set(a_keys) | set(b_keys), key=str):
                if key not in a_keys:
                    merged[key] = b_keys[key]
                elif key not in b_keys:
                    merged[key] = a_keys[key]
                else:
                    merged[key] = _merge_signatures(a_keys[key], b_keys[key])
            return {"_kind": "dict", "keys": merged}
        if kind in ("timestamp_map", "list"):
            return {
                "_kind": kind,
                "value_shape": _merge_signatures(a.get("value_shape"),
                                                 b.get("value_shape")),
            }
        return _conflict_node(a, b)

    # One side is a shape node and the other a scalar tag (or an unexpected
    # type): irreconcilable, and `{a, b}` below would choke on the unhashable
    # dict anyway.
    if isinstance(a, dict) or isinstance(b, dict):
        return _conflict_node(a, b)

    if {a, b} == {"int", "float"}:
        return "float"

    return _conflict_node(a, b)


# Envelope keys that appear EXACTLY WHEN something went wrong, and are absent
# on a clean run. `BaseCollector.collect()` attaches
# `metadata['collector_quality_issues']` only when the run raised at least one
# issue, so its presence is a diagnostic signal, not a schema change.
#
# This matters directly for member drift. The same dropout that removes a
# location from `data` now also makes the collector raise a
# `location_completeness` issue — so a degraded run changes `metadata`'s shape
# too, the envelope guard rejects it, and the feed fails the gate for the very
# act of reporting its own degradation. Verified before this was added: the
# member-drift verdict on a realistic degraded buurt payload was None.
DIAGNOSTIC_ENVELOPE_KEYS = frozenset({"collector_quality_issues"})


def prune_diagnostic_keys(sig: Any) -> Any:
    """Strip `DIAGNOSTIC_ENVELOPE_KEYS` from every dict node in a shape tree.

    The 2026-08-14 version pruned ONE node — the top level of an envelope key,
    which is where `metadata.collector_quality_issues` sits on a feed using the
    canonical `{metadata, data}` envelope. That is not the only place it sits:
    `wind_forecast` carries its ENTSO-E metadata at
    `data.entsoe_wind_generation.metadata`, INSIDE the data block, where a
    single-node prune cannot reach it. Generalising the exemption to the
    tripwire's envelope comparison (hypothesis-log H7, #45) therefore has to
    walk nested envelopes, which is what this does.

    Walks `dict` nodes ONLY, at any depth. `timestamp_map`, `list` and
    `conflict` nodes are returned untouched, and that is the whole reach:
    a collector writes `collector_quality_issues` into `metadata`
    (`collectors/base.py`, `data_fetcher.py`) and nowhere else, and metadata is
    always arrived at through plain dict keys — `metadata` on a standard
    envelope, `data.<source>.metadata` on a combined one. Both are dict nodes.

    ⚠️ **The unwalked kinds are a fail-CLOSED gap, not an impossibility.** A
    first draft walked `timestamp_map` and `list` too, on the theory that more
    reach is safer. It is not, for a prune: every node it walks is a node where
    it can erase a real difference, and those two branches could only ever
    erase one inside published RECORDS rather than envelope metadata. Measured
    before removing them (2026-09-21): patching the recursion out left every
    partition test and both end-to-end tests green, failing only two unit tests
    whose payloads no collector can produce. `conflict` was never walked, for a
    second reason — its members are JSON-encoded strings whose set is
    normalised so `_merge_signatures` stays associative, so pruning one means
    decode → prune → re-normalise → re-encode, and getting that wrong
    reintroduces the order-dependence `_conflict_node` exists to remove. Also
    measured: across all 106 committed vintages of `data/_shape_signatures.json`
    there are ZERO conflict nodes of any kind (a positive would have printed a
    feed and a JSON path).

    In every unwalked case the consequence is the same and it is the safe one:
    the key survives, the signatures differ, the feed is NOT excused, and it
    keeps failing the gate. Silently, which is why it is written down here
    rather than left to be rediscovered — if per-record diagnostics are ever
    added, this is the decision to revisit, deliberately.

    Returns the input object itself when nothing was pruned, so a payload with
    no diagnostic keys is untouched and hashes exactly as before.
    """
    if not isinstance(sig, dict):
        return sig

    kind = sig.get("_kind")
    if kind == "dict":
        keys = sig.get("keys")
        if not isinstance(keys, dict):
            return sig
        pruned: Dict[str, Any] = {}
        changed = False
        for k, v in keys.items():
            if k in DIAGNOSTIC_ENVELOPE_KEYS:
                changed = True
                continue
            pv = prune_diagnostic_keys(v)
            changed = changed or pv is not v
            pruned[k] = pv
        return {"_kind": "dict", "keys": pruned} if changed else sig

    # `timestamp_map` and `list` are deliberately NOT walked — see the
    # docstring. Falling through leaves them, and anything else, untouched.
    return sig


def classify_data_member_drift(
    previous_signature: Any,
    current_signature: Any,
    container_key: str = "data",
) -> Optional[Dict[str, List[str]]]:
    """Classify a shape diff as a pure MEMBER-SET change of the data block.

    Member-mapped feeds key their `data` block by a member name — a location
    (`weather_forecast_buurt`: Elsweide_Arnhem_NL / Elderveld_Arnhem_NL,
    `demand_weather_forecast`: eleven population centres). That key set is a
    DATA CATALOG, not schema: when a per-location fetch fails its retries the
    member simply drops out of the payload, and the feed publishes valid data
    for the members that did answer.

    NOT every dict-keyed `data` block is a member map. Several feeds key `data`
    by FIELD name — `grid_imbalance` is `{balance_delta, direction,
    imbalance_price}`, `market_history` is `{carbon_eua, gas_ttf}` — where a
    vanished key is a genuine unversioned schema break, precisely what the
    tripwire exists to catch. Telling the two apart is the whole difficulty,
    and this function alone does NOT do it: callers MUST also gate on a
    declared eligibility set (`MEMBER_MAPPED_FEEDS` in
    `scripts/detect_schema_drift.py`). The homogeneity rule below is defence in
    depth, not the gate — it rejects `grid_imbalance` on structure alone,
    because a `str`-valued map next to two `float`-valued maps is not a map of
    like things, but it cannot reject a field map whose fields happen to share
    a shape.

    The shape signature cannot tell that apart from a real structural break —
    both show up as "the `data` dict's keys changed" — so a single transient
    location dropout failed the drift tripwire and aborted the whole publish
    (2026-08-14: `Elsweide_Arnhem_NL` dropped from BOTH buurt feeds in one run;
    18 healthy feeds went unpublished as a result).

    This is the feed-level catalog-vs-shape split (see `scripts/
    detect_schema_drift.py`) applied one level deeper, and it is deliberately
    narrower than declaring the feed volatile: a volatile feed has its shape
    hash ignored outright, whereas this returns non-None ONLY when the members
    that SURVIVED are structurally identical. A member gaining or losing a
    field, or the envelope changing anywhere outside the data block, still
    reads as a real break HERE (a field change alone may still be excused by
    `classify_member_field_drift`, #79).

    Both signatures are passed through `prune_diagnostic_keys` first, so every
    condition below is evaluated on the structure a healthy run would have
    published, not on the extra key a degraded one attaches to report itself.

    Returns None (→ "not a member-set change, enforce normally") unless ALL of:
      - both signatures are plain-dict envelopes with the same top-level keys;
      - every envelope key other than `container_key` is byte-identical
        (so `metadata` moving is a real break — note that a member dropout
        leaves metadata's SHAPE untouched, since `locations` is a list-of-str
        and `location_count` an int regardless of how many there are);
      - the container is a plain dict on both sides (a timestamp-keyed data
        block collapses to `_kind: timestamp_map` and never matches here);
      - at least one member is retained — a feed emptied completely never
        reaches here: the feeds in `PRESENT_EMPTY_GRACE_FEEDS` are coerced to
        absent upstream in `data_fetcher`, and every other feed fails
        `validate_completeness` before publish. Either way an empty
        member map must not be laundered into a warning;
      - ALL members on BOTH sides share one identical signature. This is the
        homogeneity rule: a member catalog is a map of like things, so every
        member — retained, dropped, or newly arrived — has the same shape. It
        subsumes "retained members unchanged" (a survivor that lost a field no
        longer matches its peers), and it validates ADDED members too, closing
        the case where a new key arrives carrying arbitrary structure.

    KNOWN LIMIT — an added key of matching shape is accepted unconditionally.
    A genuinely new, non-member `data` key whose shape happens to match the
    members (say a `_national_aggregate` series added to `solar_forecast`)
    reports as `members recovered: _national_aggregate` and passes. It is
    structurally indistinguishable from a member returning, so this is not
    fixable here — the eligibility registry and code review are what catch it.
    Do not read the narrowness claim above as covering additions: it bounds
    what can CHANGE or VANISH, not what can appear.

    Args:
        previous_signature: `shape_signature` of the feed at the baseline.
        current_signature: `shape_signature` of the feed this run.
        container_key: envelope key holding the member map (default 'data').

    Returns:
        `{"added": [...], "removed": [...], "retained": [...]}` when the diff
        is purely a member-set change, else None.
    """
    # Diagnostic keys are pruned from BOTH sides, at every depth, before any
    # comparison below. They appear exactly on the degraded runs this
    # classifier exists to judge, so leaving them in makes a feed fail for the
    # act of reporting its own degradation. See `prune_diagnostic_keys` for
    # why the prune is recursive rather than one node deep.
    previous_signature = prune_diagnostic_keys(previous_signature)
    current_signature = prune_diagnostic_keys(current_signature)

    if not (_is_dict_signature(previous_signature)
            and _is_dict_signature(current_signature)):
        return None

    prev_keys = previous_signature.get("keys")
    curr_keys = current_signature.get("keys")
    if not isinstance(prev_keys, dict) or not isinstance(curr_keys, dict):
        return None
    if set(prev_keys) != set(curr_keys) or container_key not in prev_keys:
        return None

    # Everything outside the data block must be structurally identical. A
    # diagnostic key appearing or disappearing does not count, and is already
    # gone from both sides — see DIAGNOSTIC_ENVELOPE_KEYS and the prune above.
    for key in prev_keys:
        if key == container_key:
            continue
        if prev_keys[key] != curr_keys[key]:
            return None

    prev_data = prev_keys[container_key]
    curr_data = curr_keys[container_key]
    if not (_is_dict_signature(prev_data) and _is_dict_signature(curr_data)):
        return None
    prev_members = prev_data.get("keys")
    curr_members = curr_data.get("keys")
    if not isinstance(prev_members, dict) or not isinstance(curr_members, dict):
        return None

    retained = set(prev_members) & set(curr_members)
    if not retained:
        return None

    # Magnitude floor: a MAJORITY of the previous members must survive.
    #
    # "At least one retained" is too weak to mean anything. On the real
    # sidecar, `demand_weather_forecast` losing 10 of its 11 locations
    # satisfied it and exited 0 — and nothing downstream catches that either,
    # since one surviving location still supplies ~168 records against an
    # EXPECTED_MIN_POINTS floor of 24, and `location_completeness` is a
    # 'warning', which the workflow quality gate does not fail on.
    #
    # It also ratchets: the baseline advances on the passing run, so the next
    # run compares degraded-to-degraded and reports no drift at all. The
    # directly analogous grace in this project (PRESENT_EMPTY_GRACE_FEEDS, #42)
    # is time-boxed by UPSTREAM_EMPTY_ESCALATION_RUNS for exactly this reason.
    # A majority floor is the cheap half of that guard — it bounds how much can
    # vanish in one step, not how long it may stay vanished. The duration half
    # is deliberately not built here; tracked as issue #47.
    if len(retained) * 2 < len(prev_members):
        return None

    # Homogeneity: every member on both sides must share one signature. A
    # survivor that changed shape no longer matches its peers, so this also
    # covers the "retained members unchanged" requirement, and it validates
    # members that only appear on the current side.
    all_member_sigs = list(prev_members.values()) + list(curr_members.values())
    reference = all_member_sigs[0]
    if any(sig != reference for sig in all_member_sigs):
        return None

    added = sorted(set(curr_members) - set(prev_members))
    removed = sorted(set(prev_members) - set(curr_members))
    if not added and not removed:
        return None

    return {"added": added, "removed": removed, "retained": sorted(retained)}


def classify_nested_series_drift(
    previous_signature: Any,
    current_signature: Any,
    series_names: FrozenSet[str],
    container_key: str = "data",
) -> Optional[Dict[str, List[str]]]:
    """Classify a shape diff as whole series missing (or back) one level down.

    For `ned_production`: `data` is `{type: {forecast | actual: {ts: record}}}`.
    A series that could not be fetched leaves its type in place, possibly empty,
    so neither classifier around this one sees it as a member.

    None (enforce normally) unless the envelope and the set of types are unchanged,
    every series is named in `series_names` (so a rename still fails), at least one
    series is left, and all series on both sides share one shape. No majority floor:
    the feed may even be absent, so a mostly empty one must not cost more.

    Returns `{"added", "removed", "retained"}`, each a list of "type/series".
    """
    sides = [prune_diagnostic_keys(s) for s in (previous_signature, current_signature)]
    envelopes, types, series = [], [], []
    for side in sides:
        keys = side.get("keys") if _is_dict_signature(side) else None
        data = keys.get(container_key) if isinstance(keys, dict) else None
        if not _is_dict_signature(data) or not isinstance(data.get("keys"), dict):
            return None
        flat = {}
        for kind, node in data["keys"].items():
            if not _is_dict_signature(node) or not isinstance(node.get("keys"), dict):
                return None
            for name, sig in node["keys"].items():
                if name not in series_names:
                    return None
                flat[f"{kind}/{name}"] = sig
        envelopes.append({k: v for k, v in keys.items() if k != container_key})
        types.append(set(data["keys"]))
        series.append(flat)
    before, after = series
    if envelopes[0] != envelopes[1] or types[0] != types[1]:
        return None
    if not before or not after or set(before) == set(after):
        return None
    shapes = [*before.values(), *after.values()]
    if any(s != shapes[0] for s in shapes):
        return None
    return {"added": sorted(set(after) - set(before)),
            "removed": sorted(set(before) - set(after)),
            "retained": sorted(set(before) & set(after))}


def _member_fields(node: Any) -> Optional[Dict[str, Any]]:
    """The per-record field map of a timestamp-map member, or None.

    Only `{ts: {field: ...}}` members qualify (`load_forecast`'s NL: fields in
    `value_shape.keys`). A plain-dict member does NOT: in `energy_price_forecast`
    its keys are whole sub-envelopes (`data`, `metadata`), and losing one of
    those is not a per-record field gap. A scalar-valued timestamp map has no
    field set at all.
    """
    if not isinstance(node, dict) or node.get("_kind") != "timestamp_map":
        return None
    vs = node.get("value_shape")
    if _is_dict_signature(vs) and isinstance(vs.get("keys"), dict):
        return vs["keys"]
    return None


def _without_fields(node: Dict[str, Any], keep: Dict[str, Any]) -> Dict[str, Any]:
    """Timestamp-map `node` with its record field map replaced by `keep`."""
    return {**node, "value_shape": {**node["value_shape"], "keys": keep}}


def classify_member_field_drift(
    previous_signature: Any,
    current_signature: Any,
    container_key: str = "data",
    per_field: bool = False,
) -> Optional[Dict[str, Any]]:
    """Classify a shape diff as some members losing (or regaining) whole fields
    that a sibling member still carries (#79).

    The case: ENTSO-E publishes less actual load for ONE zone, so actual-load
    fields leave that zone's merged `value_shape` while the other zone keeps
    them. 2026-09-20 DE_LU lost `load_actual` and `forecast_error`; 2026-11-17
    NL lost only `forecast_error`, keeping `load_actual` in some record (which
    is why the collector's any-actuals check stayed silent). Both cost a whole
    day's publish; both signatures are in
    tests/fixtures/load_forecast_field_drift.json. It is the field-level twin of
    `classify_data_member_drift`: upstream published less for one member.

    Returns None (→ enforce normally) unless ALL of:
      - envelopes are plain dicts with the same keys, and every key outside
        `container_key` is identical (after `prune_diagnostic_keys`);
      - the member SET is unchanged (a member set change is the other
        classifier's case, never both at once);
      - each changed member is a timestamp map whose records differ ONLY in
        their field set, by pure removal or
        pure addition — no field retyped, nothing else in the node moved;
      - the FULL side of each changed member (before a loss, after a recovery)
        is identical to the current signature of some unchanged member.

    The last rule is the guard. A field is only excused if a sibling still
    carries it in exactly that shape, so the field demonstrably still exists in
    the feed's schema — a genuine removal takes it from every member and fails.
    It stands in for both the `MEMBER_MAPPED_FEEDS` registry (a field-keyed feed like
    `grid_imbalance` has scalar timestamp maps with no field set, so it never
    qualifies) and a check on the collector's own quality issue: the 11-17
    failing hash reproduces from a payload with NO `collector_quality_issues`,
    so keying on it would have been inert on the real incident.

    Recovery has to pass too: a degraded run that passes advances the baseline,
    so the next healthy run is a field GAIN against it.

    ``per_field`` relaxes the last rule for feeds whose members carry different
    field sets by nature (`generation_mix`: no two zones match, so the rule could
    never excuse anything). Each moved field must then be carried, before and
    after and in the same shape, by some other member, itself changed or not. A
    member may lose one field and regain another in the same run, so its entry can
    hold both keys, and ``intact`` can be empty; the extra ``carriers`` key names who
    carries each field. A member gaining a field it never had reads as "restored" if
    another carries it. No floor on how much one member may lose.
    2026-12-26: DE_LU lost `solar_actual`, NL and BE kept it, and all 20 feeds
    lost the day (tests/fixtures/generation_mix_field_drift.json).

    KNOWN LIMIT — duration. A zone that never recovers is excused once and then
    compares shrunk-to-shrunk with no drift. The same unbounded tail exists for
    member drift (#47).

    Returns:
        `{"members": {name: {"dropped": [...]} | {"restored": [...]}},
          "intact": [...]}` or None.
    """
    previous_signature = prune_diagnostic_keys(previous_signature)
    current_signature = prune_diagnostic_keys(current_signature)
    if not (_is_dict_signature(previous_signature)
            and _is_dict_signature(current_signature)):
        return None
    prev_keys = previous_signature.get("keys")
    curr_keys = current_signature.get("keys")
    if not isinstance(prev_keys, dict) or not isinstance(curr_keys, dict):
        return None
    if set(prev_keys) != set(curr_keys) or container_key not in prev_keys:
        return None
    if any(prev_keys[k] != curr_keys[k] for k in prev_keys if k != container_key):
        return None

    prev_data, curr_data = prev_keys[container_key], curr_keys[container_key]
    if not (_is_dict_signature(prev_data) and _is_dict_signature(curr_data)):
        return None
    prev_members, curr_members = prev_data.get("keys"), curr_data.get("keys")
    if not isinstance(prev_members, dict) or not isinstance(curr_members, dict):
        return None
    if set(prev_members) != set(curr_members):
        return None

    changed = sorted(m for m in prev_members if prev_members[m] != curr_members[m])
    intact = sorted(m for m in prev_members if prev_members[m] == curr_members[m])
    if not changed:
        return None
    # No separate "some member is intact" check: the sibling rule below needs
    # an intact member to match, so it already rejects that case.
    intact_sigs = [curr_members[m] for m in intact]

    verdict: Dict[str, Dict[str, List[str]]] = {}
    carriers: Dict[str, List[str]] = {}
    for m in changed:
        p, c = prev_members[m], curr_members[m]
        pf, cf = _member_fields(p), _member_fields(c)
        if pf is None or cf is None:
            return None
        if per_field:
            # Shared fields and everything around the field map must be identical.
            shared = {k: v for k, v in pf.items() if k in cf}
            if (_without_fields(p, shared) != _without_fields(c, shared)
                    or any(cf[k] != v for k, v in shared.items())):
                return None
            for f in set(pf) ^ set(cf):
                shape = pf[f] if f in pf else cf[f]
                # Before AND after: a field new in two members at once must not let
                # each vouch for the other.
                carriers[f] = [o for o in sorted(curr_members) if all(
                    (_member_fields(side[o]) or {}).get(f) == shape
                    for side in (prev_members, curr_members))]
                if not carriers[f]:
                    return None
            verdict[m] = {k: v for k, v in (("dropped", sorted(set(pf) - set(cf))),
                                            ("restored", sorted(set(cf) - set(pf)))) if v}
            continue
        if set(cf) < set(pf):
            small, full, fields, key = c, p, set(pf) - set(cf), "dropped"
        elif set(pf) < set(cf):
            small, full, fields, key = p, c, set(cf) - set(pf), "restored"
        else:
            return None
        full_fields = _member_fields(full)
        # Nothing but the field set may differ: the small side must be the full
        # side with exactly those fields removed.
        kept = {k: v for k, v in full_fields.items() if k not in fields}
        if _without_fields(full, kept) != small:
            return None
        if full not in intact_sigs:
            return None
        verdict[m] = {key: sorted(fields)}

    if per_field:
        return {"members": verdict, "intact": intact, "carriers": carriers}
    return {"members": verdict, "intact": intact}


def signature_hash(signature: Union[Dict[str, Any], str]) -> str:
    """
    Stable SHA-256 hash of a shape signature.

    Used as the compact comparison key for CI drift detection. Two
    structurally identical signatures produce the same hash regardless
    of dict insertion order (we canonicalise via sort_keys).

    Truncated to 32 hex chars (128 bits). 64 bits would already be
    sufficient against a realistic second-preimage MITM attack on the
    tripwire (~2^64 SHA-256 evaluations ≈ centuries on commodity
    hardware), but 128 bits is zero-cost future-proofing — security
    audit on 7c0de64 recommended the extension.
    """
    canonical = json.dumps(signature, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()[:32]


def signatures_for_published_feeds(
    feed_payloads: Dict[str, Dict[str, Any]],
    schema_version: str,
) -> Dict[str, Any]:
    """
    Build the sidecar payload for `data/_shape_signatures.json`.

    Args:
        feed_payloads: Mapping of feed_name (e.g. 'gas_storage') → the
            unencrypted dict that will be published for that feed (i.e.
            the output of .to_dict() before save_data_file encrypts).
        schema_version: CURRENT_SCHEMA_VERSION at the time of capture.

    Returns:
        Dict suitable for json.dump:

        {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "gas_storage.json": {
                    "shape_signature": {...},
                    "shape_hash": "abc123...",
                    "data_type": "gas_storage",   # extracted for quick CI heuristics
                    "sources": null,              # null for standalone, list for combined
                },
                ...
            }
        }
    """
    out: Dict[str, Any] = {
        "computed_at": datetime.now().astimezone().isoformat(timespec="seconds"),
        "schema_version": schema_version,
        "feeds": {},
    }
    for feed_name, payload in feed_payloads.items():
        if payload is None:
            continue
        signature = compute_shape_signature(payload)
        sig_hash = signature_hash(signature)
        meta = payload.get("metadata") if isinstance(payload, dict) else None
        data_type = (meta or {}).get("data_type") if isinstance(meta, dict) else None
        sources: Optional[List[str]] = None
        if isinstance(meta, dict) and meta.get("data_type") == "combined":
            inner = payload.get("data")
            if isinstance(inner, dict):
                sources = sorted(inner.keys())
        out["feeds"][feed_name] = {
            "shape_hash": sig_hash,
            "shape_signature": signature,
            "data_type": data_type,
            "sources": sources,
        }
    return out


def diff_signatures(
    previous: Dict[str, Any],
    current: Dict[str, Any],
) -> Dict[str, Any]:
    """
    Compare two sidecar payloads and report per-feed drift.

    Args:
        previous: Previous commit's `_shape_signatures.json` content.
        current:  Current commit's `_shape_signatures.json` content.

    Returns:
        Dict describing drift:

        {
            "schema_version_changed": True/False,
            "previous_schema_version": "2.2",
            "current_schema_version": "2.3",
            "feeds_added": [...],            # new feeds in current
            "feeds_removed": [...],          # feeds gone from current
            "feeds_changed": [               # shape differs
                {
                    "feed": "gas_storage.json",
                    "previous_hash": "abc",
                    "current_hash": "def",
                    "previous_data_type": "gas_storage",
                    "current_data_type": "gas_storage",
                    "sources_diff": {...},   # only for combined feeds
                },
                ...
            ],
            "feeds_unchanged": [...],
        }
    """
    prev_feeds = previous.get("feeds", {}) if isinstance(previous, dict) else {}
    curr_feeds = current.get("feeds", {}) if isinstance(current, dict) else {}

    prev_names = set(prev_feeds.keys())
    curr_names = set(curr_feeds.keys())

    feeds_added = sorted(curr_names - prev_names)
    feeds_removed = sorted(prev_names - curr_names)
    feeds_changed: List[Dict[str, Any]] = []
    feeds_unchanged: List[str] = []

    for name in sorted(prev_names & curr_names):
        p = prev_feeds[name]
        c = curr_feeds[name]
        if p.get("shape_hash") == c.get("shape_hash"):
            feeds_unchanged.append(name)
            continue
        entry = {
            "feed": name,
            "previous_hash": p.get("shape_hash"),
            "current_hash": c.get("shape_hash"),
            "previous_data_type": p.get("data_type"),
            "current_data_type": c.get("data_type"),
        }
        prev_sources = p.get("sources")
        curr_sources = c.get("sources")
        if prev_sources or curr_sources:
            entry["sources_diff"] = {
                "added": sorted(set(curr_sources or []) - set(prev_sources or [])),
                "removed": sorted(set(prev_sources or []) - set(curr_sources or [])),
            }
        feeds_changed.append(entry)

    prev_ver = previous.get("schema_version") if isinstance(previous, dict) else None
    curr_ver = current.get("schema_version") if isinstance(current, dict) else None

    return {
        "schema_version_changed": prev_ver != curr_ver,
        "previous_schema_version": prev_ver,
        "current_schema_version": curr_ver,
        "feeds_added": feeds_added,
        "feeds_removed": feeds_removed,
        "feeds_changed": feeds_changed,
        "feeds_unchanged": feeds_unchanged,
    }


# ---------------------------------------------------------------------------
# Shape observations — the learning record (#43)
# ---------------------------------------------------------------------------
#
# `_shape_signatures.json` plays two roles that pull in opposite directions:
#
#   1. BASELINE — what the drift tripwire diffs against. It must advance only
#      on a run that PASSED, or a genuinely broken shape becomes the new normal
#      and the break goes silent. That is what the 2026-06-10 fail-mode flip
#      exists to prevent.
#   2. HISTORY — what the span check learns from (until 2027-01-02 also
#      `derive_volatile_feeds()`, the classifier below). It must record
#      EVERY run, including failing ones, or the classifier can never learn
#      about the drift that tripped the gate.
#
# Before #43 the sidecar tried to be both, and role 1 won by accident: the
# tripwire runs before the commit step, so a failing run committed nothing and
# taught the classifier nothing. `ned_production` and `wind_forecast` failed on
# 2026-08-03 and were still unclassified five days later — the classifier could
# only ever learn from its own near-misses.
#
# Splitting the roles fixes it. Observations are append-only, written every run
# regardless of outcome, and carry only what classification needs (feed ->
# shape_hash, plus the schema_version they were seen at). They are NOT a
# baseline and must never be diffed against.

OBSERVATIONS_FILENAME = "_shape_observations.jsonl"

# ~1.3 KB per record, and the whole file is rewritten on every append, so each
# daily commit stores a fresh blob of the entire log. The cap therefore governs
# repo growth (issue #9), not just file size. Keep it a small multiple of the
# default 60-run classification window — records beyond the window are never
# read, so a larger cap is pure dead weight committed daily.
OBSERVATIONS_KEEP_LINES = 150


def observation_from_sidecar(
    sidecar: Dict[str, Any],
    spans: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Reduce a full sidecar to the compact record classification needs.

    Drops `shape_signature` (the full nested structure, kilobytes per feed) and
    keeps only the hash — volatility is "did this hash change at a fixed
    schema_version", so the structure itself is never consulted.

    `spans` (#51) is the per-member day count from `utils/span_signature`,
    carried in the SAME record rather than a parallel log. The observation log
    is already appended every run — including runs that fail the drift gate,
    which is #43's whole point — and already committed by its own workflow step
    before the gate, so a second log would be a second thing to wire and keep
    in step. This project's gotcha log has two incidents of parallel registries
    drifting apart. Omitted from the record entirely when absent, so a reader
    can tell "no spans computed" from "spans were empty".
    """
    feeds = {}
    pruned_feeds: Dict[str, str] = {}
    raw_feeds = sidecar.get("feeds")
    # Defensive: a malformed sidecar must degrade to an empty record, never
    # raise. This runs after collection but before the quality report, so an
    # exception here would discard a completed run's work.
    if isinstance(raw_feeds, dict):
        for feed, info in raw_feeds.items():
            if isinstance(info, dict) and info.get("shape_hash") is not None:
                feeds[feed] = info["shape_hash"]
                sig = info.get("shape_signature")
                if sig is not None:
                    pruned = prune_diagnostic_keys(sig)
                    if pruned is not sig:
                        pruned_feeds[feed] = signature_hash(pruned)
    record: Dict[str, Any] = {
        "observed_at": sidecar.get("computed_at"),
        "schema_version": sidecar.get("schema_version"),
        "feeds": feeds,
        # Marker, not data: it says this writer COMPUTED diagnostic-blind
        # hashes, which is what lets `volatile_feeds_from_observations` tell an
        # old record apart from a new one where nothing needed pruning. Without
        # it, "no entry in feeds_pruned" is ambiguous between the two, and the
        # classifier would have to assume the pessimistic reading forever.
        "pruned_hashes": True,
    }
    # Only the feeds whose hash actually CHANGES under the prune are listed;
    # for every other feed the pruned hash is the raw one. On the 2026-09-21
    # baseline that is 1 feed of 20, so the record grows by one line-noise
    # entry rather than doubling. The whole log is rewritten and committed
    # every run, so its size is repo growth (#9), not just file size.
    if pruned_feeds:
        record["feeds_pruned"] = pruned_feeds
    if spans:
        record["spans"] = spans
    return record


def append_shape_observation(
    path: str,
    sidecar: Dict[str, Any],
    keep: int = OBSERVATIONS_KEEP_LINES,
    spans: Optional[Dict[str, Any]] = None,
) -> Dict[str, Any]:
    """Append one observation, trimming to the newest `keep` records.

    Never raises on a malformed existing file — a corrupt learning record must
    not take down a collection run. Returns the record written.
    """
    record = observation_from_sidecar(sidecar, spans=spans)
    lines: List[str] = []
    try:
        with open(path) as f:
            lines = [ln for ln in f.read().splitlines() if ln.strip()]
    except (OSError, UnicodeDecodeError):
        lines = []
    lines.append(json.dumps(record, sort_keys=True))
    with open(path, "w") as f:
        f.write("\n".join(lines[-keep:]) + "\n")
    return record


def load_shape_observations(path: str) -> List[Dict[str, Any]]:
    """Read the observation log, skipping unparseable lines."""
    out: List[Dict[str, Any]] = []
    try:
        with open(path) as f:
            raw = f.read().splitlines()
    except (OSError, UnicodeDecodeError):
        return out
    for ln in raw:
        if not ln.strip():
            continue
        try:
            rec = json.loads(ln)
        except json.JSONDecodeError:
            continue
        if isinstance(rec, dict) and isinstance(rec.get("feeds"), dict):
            out.append(rec)
    return out


def volatile_feeds_from_observations(
    observations: List[Dict[str, Any]],
    window: int = 60,
    exclude_observed_at: Optional[str] = None,
) -> frozenset:
    """Feeds showing >1 shape_hash at the SAME schema_version in `window` runs.

    Same rule as the git-history derivation, applied to the append-only record
    so a run that FAILED the gate still counts. A versioned migration moves the
    schema_version, so its hashes land under different versions and are not
    mistaken for data-driven churn.

    `exclude_observed_at` MUST be set to the current run's `computed_at` by any
    caller that classifies the current run. This is not an optimisation — it is
    the difference between a gate and a rubber stamp. `data_fetcher` appends the
    current record before the tripwire reads the file, so without this filter a
    feed's FIRST EVER break supplies its own second hash, classifies itself as
    volatile, and is downgraded from ::error:: to ::warning::. Reproduced on the
    real log: a fabricated break in `load_forecast` (a CRITICAL_FEED, one hash
    across 75 runs) flipped the verdict to volatile and exit 0. Evidence for
    "this feed churns" has to be strictly PRIOR to the run being judged.

    DIAGNOSTIC-BLIND EVIDENCE (2026-09-21). The drift tripwire excuses a diff
    that is only `metadata.collector_quality_issues` arriving or leaving, but
    this log records the RAW hash, which still changes — so the excused churn
    was still counted as "this feed wobbles" and promoted the feed to volatile,
    downgrading every real break on it for a whole window. Measured on the real
    log: `grid_imbalance` (field-keyed, where a vanished key IS the break) sits
    on one hash today, goes volatile after ONE such flip, and stays volatile
    through subsequent clean runs — 54 of 60 records have to age out. This is
    the same trap the tripwire's `- CRITICAL_FEEDS - MEMBER_MAPPED_FEEDS`
    subtraction was written for in 2026-08-14.

    Note this predates the exemption: the flip polluted the log before it too,
    because the observation is committed BEFORE the gate. The exemption did not
    create the promotion, it removed the exit 1 that made it visible.

    So records now carry `pruned_hashes: true` plus a `feeds_pruned` map of the
    feeds whose hash changes under `prune_diagnostic_keys`. Per feed, the blind
    evidence is used only when EVERY record in the window supplies it; a window
    still holding pre-2026-09-21 records falls back to raw hashes, which is
    exactly the old behaviour. The improvement therefore arrives by itself as
    the window rolls, and nothing has to be backfilled or reinterpreted — a
    mixed window is the one case where a naive switch would invent churn where
    there was none.
    """
    if exclude_observed_at is not None:
        observations = [
            r for r in observations if r.get("observed_at") != exclude_observed_at
        ]
    seen: Dict[str, Dict[Any, set]] = {}
    blind: Dict[str, Dict[Any, set]] = {}
    # Per feed: did EVERY record in the window that mentions it come from a
    # writer that computed diagnostic-blind hashes? Only then is the blind
    # evidence complete enough to judge on.
    blind_complete: Dict[str, bool] = {}
    for rec in observations[-window:] if window else observations:
        version = rec.get("schema_version")
        has_blind = bool(rec.get("pruned_hashes"))
        pruned = rec.get("feeds_pruned") or {}
        for feed, h in (rec.get("feeds") or {}).items():
            if h is None:
                continue
            seen.setdefault(feed, {}).setdefault(version, set()).add(h)
            if not has_blind:
                blind_complete[feed] = False
                continue
            blind_complete.setdefault(feed, True)
            # A feed absent from `feeds_pruned` on a blind-capable record is a
            # feed the prune did not change, so its blind hash IS its raw one.
            blind.setdefault(feed, {}).setdefault(version, set()).add(
                pruned.get(feed, h)
            )
    out = set()
    for feed, by_version in seen.items():
        evidence = blind.get(feed, {}) if blind_complete.get(feed) else by_version
        if any(len(hashes) > 1 for hashes in evidence.values()):
            out.add(feed)
    return frozenset(out)
