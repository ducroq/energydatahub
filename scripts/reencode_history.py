#!/usr/bin/env python3
"""Gzip every encrypted data file inside git history (#9, memory/archive/work-item-compress-archive.md).

    git clone --bare --no-local --single-branch -b main <repo> <copy>
    venv/bin/python scripts/reencode_history.py rewrite <copy>
    venv/bin/python scripts/reencode_history.py verify <original> <copy>

`rewrite` changes <copy> in place and pushes nothing. It refuses a repo with a working tree, a
mirror (the backup is one) and a repo with any ref besides main. Commit signatures are dropped.
A blob is re-encoded when it passes our HMAC and is not gzipped yet; every other blob keeps its
bytes. The JSON text itself is kept byte for byte. The IV is derived from the old message with
the HMAC key, so two runs give the same commit hashes.

`verify` pairs the commits and compares message, author, dates, parents and every path; each
changed blob must decrypt to the same bytes, and no blob of ours may be left ungzipped. Exit 1 on
any difference.
"""
import argparse
import base64
import gzip
import hashlib
import hmac
import os
import subprocess
import sys
from collections import Counter
from concurrent.futures import ProcessPoolExecutor
from pathlib import Path

from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))
from utils.helpers import load_config  # noqa: E402
from utils.secure_data_handler import GZIP_MAGIC  # noqa: E402


def load_keys():
    cfg = load_config(str(ROOT))
    return [base64.b64decode(cfg.get("security_keys", k)) for k in ("encryption", "hmac")]


def open_blob(blob, enc_key, mac_key):
    """The plaintext bytes (possibly gzipped), or None when this is not one of our messages."""
    body = blob.strip()
    if len(body) < 88:
        return None
    try:
        raw = base64.b64decode(body, validate=True)
    except ValueError:
        return None
    if len(raw) < 64 or len(raw) % 16 or not hmac.compare_digest(
            hmac.new(mac_key, raw[:-32], hashlib.sha256).digest(), raw[-32:]):
        return None
    dec = Cipher(algorithms.AES(enc_key), modes.CBC(raw[:16])).decryptor()
    padded = dec.update(raw[16:-32]) + dec.finalize()
    return padded[:-padded[-1]]


def looks_encrypted(blob):
    try:
        return len(blob.strip()) >= 88 and len(base64.b64decode(blob.strip(), validate=True)) % 16 == 0
    except ValueError:
        return False


def reencode(blob, enc_key, mac_key):
    """(new blob, outcome). The blob is returned unchanged unless the outcome is 're-encoded'."""
    plain = open_blob(blob, enc_key, mac_key)
    if plain is None:
        return blob, "ENCRYPTED, HMAC FAILS" if looks_encrypted(blob) else "not encrypted"
    if plain.startswith(GZIP_MAGIC):
        return blob, "already gzipped"
    packed = gzip.compress(plain, mtime=0)
    iv = hmac.new(mac_key, b"reencode-iv" + blob.strip(), hashlib.sha256).digest()[:16]
    pad = 16 - len(packed) % 16
    enc = Cipher(algorithms.AES(enc_key), modes.CBC(iv)).encryptor()
    signed = iv + enc.update(packed + bytes([pad]) * pad) + enc.finalize()
    signed += hmac.new(mac_key, signed, hashlib.sha256).digest()
    new = base64.b64encode(signed) + blob[len(blob.rstrip()):]
    back = open_blob(new, enc_key, mac_key)
    if back is None or gzip.decompress(back) != plain:
        raise RuntimeError("re-encoded blob does not read back equal")
    return new, "re-encoded"


def git(repo, *args):
    return subprocess.run(["git", "-C", str(repo), *args], check=True, capture_output=True).stdout


def rewrite(repo):
    if git(repo, "rev-parse", "--is-bare-repository").strip() != b"true":
        sys.exit("refusing: not a bare copy")
    if subprocess.run(["git", "-C", str(repo), "config", "--get-regexp", r"^remote\..*\.mirror$"],
                      capture_output=True).stdout:
        sys.exit("refusing: this is a mirror, and the mirror is the backup")
    refs = git(repo, "for-each-ref", "--format=%(refname)").split()
    if refs != [b"refs/heads/main"]:
        sys.exit(f"refusing: expected only refs/heads/main, found {len(refs)} refs")
    keys = load_keys()
    sys.path.append("/usr/lib/python3/dist-packages")  # apt package git-filter-repo
    import git_filter_repo as fr
    count, before, after = Counter(), 0, 0

    def on_blob(blob, _metadata):
        nonlocal before, after
        new, outcome = reencode(blob.data, *keys)
        count[outcome] += 1
        if outcome == "re-encoded":
            before, after = before + len(blob.data), after + len(new)
            blob.data = new

    os.chdir(repo)
    # Keep empty and merge commits and the text of every message: augur looks commits up by them.
    args = fr.FilteringOptions.parse_args(
        ["--force", "--prune-empty", "never", "--prune-degenerate", "never",
         "--preserve-commit-hashes", "--preserve-commit-encoding"])
    fr.RepoFilter(args, blob_callback=on_blob).run()
    print(dict(count), f"re-encoded bytes {before:,} -> {after:,}")


def commits(repo, rev):
    out = git(repo, "log", "--topo-order", "--reverse", "-z",
              "--format=%H%x01%P%x01%an%x01%ae%x01%aI%x01%cn%x01%ce%x01%cI%x01%B", rev)
    return [c.split(b"\x01", 8) for c in out.split(b"\0") if c]


def changes(repo, rev):
    """{commit: [(parent index, {path: (mode, blob)})]}: its diff against every parent."""
    out = git(repo, "log", "--topo-order", "--reverse", "--root", "-m", "--raw", "--no-renames",
              "--no-abbrev", "-z", "--format=%x02%H", rev)
    result = {}
    for part in out.split(b"\x02")[1:]:
        commit, *rest = part.replace(b"\n", b"\0").split(b"\0")
        fields = [f for f in rest if f]
        if len(commit) != 40 or len(fields) % 2 or not all(f.startswith(b":") for f in fields[::2]):
            sys.exit(f"FAIL: cannot parse the diff of {commit!r} (control character in a path?)")
        diff = {path: (meta.split()[1], meta.split()[3], meta.split()[4])
                for meta, path in zip(fields[::2], fields[1::2])}
        result.setdefault(commit, []).append(diff)
    return result


def read_blobs(repo, oids):
    with subprocess.Popen(["git", "-C", str(repo), "cat-file", "--batch"],
                          stdin=subprocess.PIPE, stdout=subprocess.PIPE) as proc:
        for oid in oids:
            proc.stdin.write(oid + b"\n")
            proc.stdin.flush()
            size = int(proc.stdout.readline().split()[2])
            yield proc.stdout.read(size)
            proc.stdout.read(1)
        proc.stdin.close()


def compare_blobs(job):
    old, new, pairs, keys = job
    bad = []
    for (oid, nid), a, b in zip(pairs, read_blobs(old, [p[0] for p in pairs]),
                                read_blobs(new, [p[1] for p in pairs])):
        a, b = open_blob(a, *keys), open_blob(b, *keys)
        if a is None or a.startswith(GZIP_MAGIC) or b is None or not b.startswith(GZIP_MAGIC) or gzip.decompress(b) != a:
            bad.append(f"blob {oid.decode()} -> {nid.decode()}: content differs")
    return bad


def count_ours(job):
    """(blobs of ours, those not gzipped)."""
    repo, oids, keys = job
    plain = [p for p in (open_blob(b, *keys) for b in read_blobs(repo, oids)) if p is not None]
    return len(plain), sum(not p.startswith(GZIP_MAGIC) for p in plain)


def verify(old, new, rev):
    keys = load_keys()
    olds, news = commits(old, rev), commits(new, rev)
    if len(olds) != len(news):
        sys.exit(f"FAIL: {len(olds)} commits became {len(news)}")
    mapped = dict(line.split() for line in
                  (Path(new) / "filter-repo" / "commit-map").read_bytes().splitlines()[1:])
    by_hash = {c[0]: c for c in news}
    old_diffs, new_diffs = changes(old, rev), changes(new, rev)
    errors, pairs, paths = [], set(), 0
    for o in olds:
        name = o[0].decode()
        n = by_hash.get(mapped.get(o[0]))
        if n is None:
            errors.append(f"{name}: no counterpart")
            continue
        if [mapped.get(p) for p in o[1].split()] != n[1].split() or o[2:] != n[2:]:
            errors.append(f"{name}: parents or metadata differ")
        # Equal roots and equal diffs against every parent make every tree equal.
        od, nd = old_diffs.get(o[0], []), new_diffs.get(n[0], [])
        if [d.keys() for d in od] != [d.keys() for d in nd]:
            errors.append(f"{name}: different paths changed")
            continue
        for a, b in zip(od, nd):
            paths += len(a)
            for path, (mode, oid, status) in a.items():
                if (mode, status) != (b[path][0], b[path][2]):
                    errors.append(f"{name}: mode or status of {path.decode()} differs")
                if oid != b[path][1]:
                    pairs.add((oid, b[path][1]))
    jobs = min(4, os.cpu_count() or 1)
    ordered = sorted(pairs)
    with ProcessPoolExecutor(jobs) as pool:
        for bad in pool.map(compare_blobs, [(old, new, ordered[i::jobs], keys) for i in range(jobs)]):
            errors += bad
        blobs = sorted({entry[1] for diffs in new_diffs.values() for diff in diffs
                        for entry in diff.values()} - {b"0" * 40})
        counts = list(pool.map(count_ours, [(new, blobs[i::jobs], keys) for i in range(jobs)]))
    ours, left = (sum(c) for c in zip(*counts))
    if not ours:
        errors.append("no blob decrypts with these keys")
    if left:
        errors.append(f"{left} of our {ours} blobs are not gzipped")
    print(f"{len(olds)} commits, {paths} path changes, {len(pairs)} changed blobs, "
          f"{ours} encrypted blobs, {len(errors)} errors")
    print("\n".join(errors[:20]))
    return 1 if errors else 0


if __name__ == "__main__":
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    sub = p.add_subparsers(dest="cmd", required=True)
    sub.add_parser("rewrite").add_argument("copy", type=Path)
    v = sub.add_parser("verify")
    v.add_argument("original", type=Path)
    v.add_argument("copy", type=Path)
    v.add_argument("--rev", default="main")
    a = p.parse_args()
    if a.cmd == "rewrite":
        rewrite(a.copy.resolve())
    else:
        sys.exit(verify(a.original.resolve(), a.copy.resolve(), a.rev))
