#!/usr/bin/env python3
"""Name the fields missing from a run whose shape hash the drift gate blocked.

The log keeps only hashes, and a blocked run's files are gone by the next try. This
drops fields from the last published shape (data/_shape_signatures.json) until the hash
equals the blocked one. It finds pure losses of up to --max-drop fields; a gained or
retyped field, or a metadata change, prints "no match".

    venv/bin/python scripts/explain_shape_hash.py generation_mix.json 9a778c32
"""
import argparse
import copy
import json
import sys
from itertools import combinations
from pathlib import Path

REPO_ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(REPO_ROOT))

from utils.shape_signature import signature_hash  # noqa: E402


def field_paths(node, path=()):
    """Path of every named key in a signature, outermost first."""
    if not isinstance(node, dict):
        return
    for name, child in (node.get("keys") or {}).items():
        yield path + ("keys", name)
        yield from field_paths(child, path + ("keys", name))
    yield from field_paths(node.get("value_shape"), path + ("value_shape",))


def without(signature, paths):
    out = copy.deepcopy(signature)
    for path in paths:
        node = out
        for step in path[:-1]:
            node = node[step]
        del node[path[-1]]
    return out


def explain(signature, wanted, max_drop=2):
    """Smallest set of dropped fields whose hash starts with `wanted`, or None."""
    paths = list(field_paths(signature))
    for n in range(1, max_drop + 1):
        for combo in combinations(paths, n):
            if any(a != b and b[:len(a)] == a for a in combo for b in combo):
                continue  # a field inside a dropped member
            if signature_hash(without(signature, combo)).startswith(wanted):
                return ["/".join(s for s in p if s not in ("keys", "value_shape")) for p in combo]
    return None


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("feed")
    ap.add_argument("hash", help="the blocked hash, or its first 8+ characters")
    ap.add_argument("--sidecar", default=str(REPO_ROOT / "data" / "_shape_signatures.json"))
    ap.add_argument("--max-drop", type=int, default=2)
    args = ap.parse_args()
    if len(args.hash) < 8:
        ap.error("give at least 8 characters of the hash")
    entry = json.loads(Path(args.sidecar).read_text())["feeds"].get(args.feed)
    if not entry or not entry.get("shape_signature"):
        ap.error(f"no shape signature for {args.feed} in {args.sidecar}")
    if signature_hash(entry["shape_signature"]).startswith(args.hash):
        print("same shape as the baseline: nothing is missing")
        return 0
    found = explain(entry["shape_signature"], args.hash, args.max_drop)
    print("missing: " + ", ".join(found) if found else f"no match with up to {args.max_drop} fields dropped")
    return 0 if found else 1


if __name__ == "__main__":
    sys.exit(main())
