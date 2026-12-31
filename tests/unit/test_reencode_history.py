"""scripts/reencode_history.py (#9): only our uncompressed blobs change, and verify sees damage."""
import base64
import gzip
import os
import shutil
import subprocess
from pathlib import Path

import pytest

from scripts import reencode_history as rh
from utils.secure_data_handler import SecureDataHandler

KEYS = [os.urandom(32), os.urandom(32)]
DATA = {"a": [1.5, None], "b": "é"}


def blob(compress=False, data=DATA):
    return SecureDataHandler(*KEYS).encrypt_and_sign(data, compress=compress).encode()


def test_reencoded_blob_reads_back_equal_and_is_reproducible():
    old = blob() + b"\n"
    new, outcome = rh.reencode(old, *KEYS)
    assert outcome == "re-encoded" and new.endswith(b"\n")
    assert SecureDataHandler(*KEYS).decrypt_and_verify(new.decode()) == DATA
    assert gzip.decompress(rh.open_blob(new, *KEYS)) == rh.open_blob(old, *KEYS)
    assert rh.reencode(old, *KEYS)[0] == new


def test_other_blobs_keep_their_bytes():
    foreign = SecureDataHandler(os.urandom(32), os.urandom(32)).encrypt_and_sign(DATA).encode()
    for other in (blob(compress=True), foreign, b'{"plain": 1}' * 20, b"", b"\x00\xff" * 100):
        new, outcome = rh.reencode(other, *KEYS)
        assert new == other and outcome != "re-encoded"


def git(repo, *args, **env):
    who = {f"GIT_{r}_{k}": "t@example.org" for r in ("AUTHOR", "COMMITTER") for k in ("NAME", "EMAIL")}
    dates = {"GIT_AUTHOR_DATE": "2026-01-01T00:00:00Z", "GIT_COMMITTER_DATE": "2026-01-02T00:00:00Z"}
    return subprocess.run(["git", "-C", str(repo), "-c", "commit.gpgsign=false", *args], check=True,
                          capture_output=True, env={**os.environ, **who, **dates, **env}).stdout


@pytest.fixture
def repos(tmp_path, monkeypatch):
    """A history with a merge, an empty commit, a deletion and plain files, and its rewritten copy."""
    monkeypatch.setattr(rh, "load_keys", lambda: KEYS)
    monkeypatch.chdir(tmp_path)  # rewrite() changes directory; this restores it
    old, new = tmp_path / "old", tmp_path / "new"
    git(tmp_path, "init", "-q", "-b", "main", str(old))

    def commit(message, **files):
        for name, content in files.items():
            (old / name).write_bytes(content)
        git(old, "add", "-A")
        git(old, "commit", "-q", "--allow-empty", "-m", message)

    commit("Update energy data 1", a=blob(), plain=b'{"x": 1}')
    git(old, "checkout", "-q", "-b", "side")
    commit("side", b=blob(data={"b": 2}))
    git(old, "checkout", "-q", "main")
    commit("Update energy data 2", c=blob(compress=True), d=blob(data={"d": 4}))
    git(old, "merge", "-q", "--no-ff", "-m", "Merge side", "side")
    commit("empty")
    (old / "d").unlink()
    commit("delete d")
    git(old, "branch", "-D", "side")
    git(tmp_path, "clone", "-q", "--bare", "--no-local", "--single-branch", "-b", "main", str(old), str(new))
    return old, new


needs_filter_repo = pytest.mark.skipif(
    not Path("/usr/lib/python3/dist-packages/git_filter_repo.py").exists(), reason="git-filter-repo missing")


@needs_filter_repo
def test_rewrite_passes_verify_and_a_skipped_rewrite_does_not(repos, monkeypatch, capsys):
    old, new = repos
    rh.rewrite(new)
    assert rh.verify(old, new, "main") == 0
    assert "6 commits" in capsys.readouterr().out
    monkeypatch.setattr(rh, "load_keys", lambda: [os.urandom(32), os.urandom(32)])
    assert rh.verify(old, new, "main") == 1
    assert "no blob decrypts" in capsys.readouterr().out


def recommit(repo, tree=None, parents=None, message=None, **env):
    """Replace the tip of the rewritten copy, keeping the commit map in step."""
    tip = git(repo, "rev-parse", "main").decode().strip()
    tree = tree or git(repo, "rev-parse", "main^{tree}").decode().strip()
    parents = parents or git(repo, "log", "-1", "--format=%P", "main").decode().split()
    args = [x for p in parents for x in ("-p", p)]
    new = git(repo, "commit-tree", tree, *args, "-m", message or "delete d", **env).decode().strip()
    git(repo, "update-ref", "refs/heads/main", new)
    commit_map = repo / "filter-repo" / "commit-map"
    commit_map.write_text(commit_map.read_text().replace(tip, new))


def edited_tree(repo, edit):
    lines = git(repo, "ls-tree", "main").decode().splitlines()
    return subprocess.run(["git", "-C", str(repo), "mktree"], input="\n".join(edit(lines)) + "\n",
                          check=True, capture_output=True, text=True).stdout.strip()


def add_blob(repo, content):
    return subprocess.run(["git", "-C", str(repo), "hash-object", "-w", "--stdin"], input=content,
                          check=True, capture_output=True).stdout.decode().strip()


def swap(repo, name, content):
    oid = add_blob(repo, content)
    return lambda lines: [f"100644 blob {oid}\t{name}" if x.endswith("\t" + name) else x for x in lines]


@needs_filter_repo
@pytest.mark.parametrize("damage, expected", [
    ("message", "metadata differ"), ("date", "metadata differ"), ("parent", "parents"),
    ("path", "different paths"), ("mode", "different paths"), ("content", "content differs"),
    ("twice", "content differs"), ("left", "not gzipped"), ("commit", "commits became"),
])
def test_verify_rejects_damage(repos, damage, expected, capsys):
    old, new = repos
    rh.rewrite(new)
    if damage == "message":
        recommit(new, message="other")
    elif damage == "date":
        recommit(new, GIT_COMMITTER_DATE="2026-03-03T00:00:00Z")
    elif damage == "parent":
        recommit(new, parents=git(new, "rev-parse", "main~1", "main~2").decode().split())
    elif damage == "path":
        recommit(new, edited_tree(new, lambda ls: [x for x in ls if not x.endswith("\tplain")]))
    elif damage == "mode":
        recommit(new, edited_tree(new, lambda ls: [x.replace("100644", "100755") for x in ls]))
    elif damage == "commit":
        git(new, "update-ref", "refs/heads/main", "main~1")
    else:
        # Change blob `a` or `c` everywhere: rewrite the history once more with one blob replaced.
        name = "c" if damage == "twice" else "a"
        source = git(old, "cat-file", "blob", f"main:{name}")
        bad = {"content": blob(compress=True, data={"a": 9}), "left": source}.get(damage)
        if damage == "twice":
            handler_plain = rh.open_blob(source, *KEYS)
            bad = seal(gzip.compress(handler_plain))
        replace_everywhere(old, new, source, bad)
    try:
        assert rh.verify(old, new, "main") == 1
        out = capsys.readouterr().out
    except SystemExit as stop:
        out = str(stop)
    assert expected in out


def seal(plain):
    """Encrypt raw bytes the way SecureDataHandler does."""
    import hashlib
    import hmac
    from cryptography.hazmat.primitives.ciphers import Cipher, algorithms, modes
    iv, pad = os.urandom(16), 16 - len(plain) % 16
    enc = Cipher(algorithms.AES(KEYS[0]), modes.CBC(iv)).encryptor()
    body = iv + enc.update(plain + bytes([pad]) * pad) + enc.finalize()
    return base64.b64encode(body + hmac.new(KEYS[1], body, hashlib.sha256).digest())


def replace_everywhere(old, new, source, bad):
    """Redo the rewrite from a fresh clone, with one source blob mapped to `bad`."""
    shutil.rmtree(new)
    git(old.parent, "clone", "-q", "--bare", "--no-local", "--single-branch", "-b", "main", str(old), str(new))
    real = rh.reencode
    rh.reencode = lambda b, *k: (bad, "re-encoded") if b == source else real(b, *k)
    try:
        rh.rewrite(new)
    finally:
        rh.reencode = real


def test_rewrite_refuses_the_backup_and_extra_refs(repos, tmp_path):
    old, new = repos
    git(tmp_path, "clone", "-q", "--mirror", str(old), str(tmp_path / "mirror"))
    git(new, "tag", "keep")
    for repo, reason in ((old, "bare"), (tmp_path / "mirror", "mirror"), (new, "refs")):
        before = git(repo, "rev-parse", "main")
        with pytest.raises(SystemExit, match=reason):
            rh.rewrite(repo)
        assert git(repo, "rev-parse", "main") == before
