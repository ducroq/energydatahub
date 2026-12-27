"""scripts/explain_shape_hash.py, on the 2026-12-26 incident."""
import json
import subprocess
import sys
from pathlib import Path

ROOT = Path(__file__).resolve().parents[2]
FIXTURE = json.loads((ROOT / "tests/fixtures/generation_mix_field_drift.json").read_text())


def run(tmp_path, wanted, *extra):
    sidecar = tmp_path / "s.json"
    sidecar.write_text(json.dumps({"feeds": {"generation_mix.json": {
        "shape_signature": FIXTURE["baseline"]["signature"]}}}))
    return subprocess.run([sys.executable, str(ROOT / "scripts/explain_shape_hash.py"),
                           "generation_mix.json", wanted, "--sidecar", str(sidecar), *extra],
                          capture_output=True, text=True)


def test_names_the_missing_field(tmp_path):
    p = run(tmp_path, "9a778c32")
    assert p.returncode == 0 and p.stdout.strip() == "missing: data/DE_LU/solar_actual", p.stdout + p.stderr


def test_unknown_hash_is_no_match(tmp_path):
    p = run(tmp_path, "0" * 32, "--max-drop", "1")
    assert p.returncode == 1 and "no match" in p.stdout


def test_baseline_hash_says_nothing_is_missing(tmp_path):
    p = run(tmp_path, FIXTURE["baseline"]["hash"])
    assert p.returncode == 0 and "same shape" in p.stdout
