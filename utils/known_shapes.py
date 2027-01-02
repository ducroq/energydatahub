"""The fullest shape each feed has had, so that a gap is told apart from a schema break.

Something that only goes MISSING (a zone, a source, a field) is a gap at the source: the
drift gate publishes, and names it on every run until it is back (Jeroen, 2027-01-01, after
four slots were lost to ENTSO-E gaps). Something added or retyped is a schema break and still
blocks, and so does losing what Augur's production forecast needs (ESSENTIAL_PATHS).

Yesterday's sidecar cannot be the baseline for this: after a published gap it holds the
smaller shape, and the recovery would read as an addition. `data/_known_shapes.json` keeps
the full one. Only a passing run writes it. What goes missing on the day of a schema_version
bump is retired: that is how a field is dropped on purpose.
"""
from typing import Any, Dict, Iterable, List, Optional

from utils.shape_signature import prune_diagnostic_keys, signature_hash

KNOWN_SHAPES_FILENAME = "_known_shapes.json"

# What the day is not worth publishing without. Augur's production forecast reads these
# two (its ml/data/consolidate.py); elspot and epex are worse stand-ins for the first.
ESSENTIAL_PATHS: Dict[str, tuple] = {
    "energy_price_forecast.json": ("data/entsoe/data",),
    "load_forecast.json": ("data/NL/load_forecast",),
}

_EMPTY_DICT = {"_kind": "dict", "keys": {}}


def _is_empty(node: Any) -> bool:
    """A JSON null, an empty list's content, or an empty dict: no structure to compare."""
    return (node is None or node == "null" or node == _EMPTY_DICT
            or (isinstance(node, dict) and node.get("_kind") == "list"
                and node.get("value_shape") is None))


def _walk(known: Any, current: Any, path: str, missing: List[str], breaks: List[str],
          retired: frozenset) -> Any:
    """Append what `current` lacks or breaks; return the union (today wins on a break)."""
    if known == current or _is_empty(known):
        return current
    if _is_empty(current):
        missing.append(path)
        return current if path in retired else known
    if not (isinstance(known, dict) and isinstance(current, dict)
            and known.get("_kind") == current.get("_kind")):
        breaks.append(f"{path} changed type")
        return current
    if known.get("_kind") in ("timestamp_map", "list"):
        return {**known, "value_shape": _walk(
            known.get("value_shape"), current.get("value_shape"), path, missing, breaks, retired)}
    if known.get("_kind") != "dict":
        breaks.append(f"{path} changed")
        return current
    a, b, out = known["keys"], current["keys"], {}
    for key in sorted(set(a) | set(b)):
        sub = f"{path}/{key}" if path else key
        if key not in b:
            missing.append(sub)
            if sub not in retired:
                out[key] = a[key]
        elif key not in a:
            breaks.append(f"{sub} is new")
            out[key] = b[key]
        else:
            out[key] = _walk(a[key], b[key], sub, missing, breaks, retired)
    return {"_kind": "dict", "keys": out}


def compare(known: Any, current: Any, retired: Iterable[str] = ()) -> Dict[str, Any]:
    """{'missing': [path], 'breaks': [text], 'union': signature} of `current` against `known`.

    A missing path in `retired` is left out of the union.
    """
    missing: List[str] = []
    breaks: List[str] = []
    union = _walk(prune_diagnostic_keys(known), prune_diagnostic_keys(current), "",
                  missing, breaks, frozenset(retired))
    return {"missing": missing, "breaks": breaks, "union": union}


def essential_missing(feed: str, missing: Iterable[str]) -> List[str]:
    """The ESSENTIAL_PATHS of `feed` that are gone, whether themselves or with a parent."""
    return [e for e in ESSENTIAL_PATHS.get(feed, ())
            if any(m == "" or e == m or e.startswith(m + "/") for m in missing)]


def baseline_feeds(previous: Dict[str, Any], known: Optional[Dict[str, Any]],
                   current: Dict[str, Any]) -> Dict[str, Any]:
    """`previous` (a sidecar) with each feed's fullest known shape in place of yesterday's.

    A feed absent yesterday and back today is compared too, not waved through as new.
    """
    if not known or known.get("schema_version") != previous.get("schema_version"):
        return previous
    feeds = dict(previous.get("feeds") or {})
    for name, full in (known.get("feeds") or {}).items():
        if full.get("shape_signature") and (name in feeds or name in (current.get("feeds") or {})):
            feeds[name] = {**feeds.get(name, {}), "shape_signature": full["shape_signature"],
                           "shape_hash": signature_hash(full["shape_signature"])}
    return {**previous, "feeds": feeds}


def advance(known: Optional[Dict[str, Any]], baseline: Dict[str, Any], current: Dict[str, Any],
            day: str, untracked: frozenset = frozenset()) -> Dict[str, Any]:
    """The file's next content after a PASSING run on `day`.

    A feed in `untracked` (shape varies by design) keeps today's shape: its union would only
    grow and report old keys as missing for ever. A feed absent today keeps its entry.
    On a version bump, what goes missing that day is retired; a gap that was already open is
    the source's, and is kept, or its recovery would block.
    """
    version = current.get("schema_version")
    bumped = baseline.get("schema_version") != version
    out = dict((known or {}).get("feeds") or {})
    for name, entry in (current.get("feeds") or {}).items():
        sig = entry.get("shape_signature")
        if sig is None:
            continue
        full = (out.get(name) or (baseline.get("feeds") or {}).get(name) or {}).get("shape_signature")
        if full is None or name in untracked:
            out[name] = {"shape_signature": prune_diagnostic_keys(sig), "missing": {}}
            continue
        since = (out.get(name) or {}).get("missing") or {}
        verdict = compare(full, sig)
        if bumped:
            retired = [m for m in verdict["missing"] if m not in since]
            verdict = compare(full, sig, retired)
            verdict["missing"] = [m for m in verdict["missing"] if m in since]
        out[name] = {"shape_signature": verdict["union"],
                     "missing": {m: since.get(m, day) for m in verdict["missing"]}}
    return {"schema_version": version, "feeds": dict(sorted(out.items()))}
