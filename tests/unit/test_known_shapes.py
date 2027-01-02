"""A gap at the source publishes with a warning; a schema break, or losing what Augur's
production forecast needs, blocks (Jeroen, 2027-01-02). Day by day, through the real script."""
import copy
import json
import os
import shutil
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
sys.path.insert(0, str(REPO_ROOT))

from utils.known_shapes import (  # noqa: E402
    ESSENTIAL_PATHS, KNOWN_SHAPES_FILENAME, compare, essential_missing)
from utils.shape_signature import compute_shape_signature, signature_hash  # noqa: E402

TS = "2027-01-01T00:00:00+01:00"


def _load(nl=("load_forecast", "load_actual"), de=("load_forecast", "load_actual")):
    zones = {z: {TS: {f: 1.0 for f in fields}} for z, fields in (("NL", nl), ("DE_LU", de)) if fields}
    return {"metadata": {"units": "MW"}, "data": zones}


def _prices(sources=("entsoe", "elspot")):
    return {"metadata": {"v": "1"},
            "data": {s: {"metadata": {"units": "EUR/MWh"}, "data": {TS: 1.0}} for s in sources}}


def _gas(**extra):
    return {"metadata": {"units": "GWh"}, "data": {"entry": {TS: 1.0}, "exit": {TS: 2.0}, **extra}}


class Repo:
    """A clone as the collector has it: a blocked day is reset, a passing day is committed."""

    def __init__(self, path):
        self.path, self.day = path, 0
        (path / "data").mkdir(parents=True)
        (path / "scripts").mkdir()
        shutil.copy(REPO_ROOT / "scripts" / "detect_schema_drift.py", path / "scripts")
        shutil.copytree(REPO_ROOT / "utils", path / "utils",
                        ignore=shutil.ignore_patterns("__pycache__"))
        self._git("init", "-q")
        self._git("add", "scripts", "utils")
        self._git("commit", "-qm", "code")

    def _git(self, *args):
        subprocess.run(["git", "-c", "user.name=t", "-c", "user.email=t@t", *args],
                       cwd=self.path, check=True, capture_output=True)

    def run(self, version="2.4", record=True, **feeds):
        """One day's run. Returns (exit code, stdout, the field_drift note)."""
        self.day += 1
        entries = {}
        for name, payload in feeds.items():
            sig = compute_shape_signature(payload)
            entries[f"{name}.json"] = {"shape_signature": sig, "shape_hash": signature_hash(sig),
                                       "data_type": name, "sources": None}
        (self.path / "data" / "_shape_signatures.json").write_text(json.dumps({
            "schema_version": version, "computed_at": f"2027-01-{self.day:02d}T18:30:00+00:00",
            "feeds": entries}))
        out = self.path.parent / "gh_output"
        out.write_text("")
        r = subprocess.run([sys.executable, "scripts/detect_schema_drift.py", "--previous-ref", "HEAD",
                            *(["--record"] if record else [])],
                           cwd=self.path, capture_output=True, text=True,
                           env={**os.environ, "GITHUB_OUTPUT": str(out)})
        if r.returncode == 0:
            self._git("add", "data")
            self._git("commit", "-qm", "data")
        else:
            self._git("checkout", "-q", "--", ".")
            self._git("clean", "-fdq")
        note = "".join(line.split("=", 1)[1] for line in out.read_text().splitlines()
                       if line.startswith("field_drift="))
        return r.returncode, r.stdout + r.stderr, note


@pytest.fixture
def repo(tmp_path):
    return Repo(tmp_path / "repo")


class TestDayByDay:
    def test_a_gap_publishes_is_named_daily_and_recovers(self, repo):
        assert repo.run(load_forecast=_load())[0] == 0
        for _ in range(3):
            code, out, note = repo.run(load_forecast=_load(de=("load_actual",)))
            assert code == 0, out
            assert note == "load_forecast.json: missing DE_LU/load_forecast (since 2027-01-02)"
        code, out, note = repo.run(load_forecast=_load())
        assert (code, note) == (0, ""), out

    def test_partial_recovery_then_another_gap(self, repo):
        days = [_load(), _load(de=()), _load(de=("load_forecast",)), _load(de=("load_actual",)), _load()]
        assert [repo.run(load_forecast=d)[0] for d in days] == [0] * 5

    @pytest.mark.parametrize("bad", [_load(nl=("load_actual",)), _load(nl=())])
    def test_losing_the_dutch_load_forecast_blocks_every_day(self, repo, bad):
        repo.run(load_forecast=_load())
        for _ in range(2):
            code, out, _n = repo.run(load_forecast=bad)
            assert code == 1
            assert "::error::load_forecast.json: essential data/NL/load_forecast is missing" in out
        assert repo.run(load_forecast=_load())[0] == 0

    def test_essential_loss_blocks_during_another_gap(self, repo):
        repo.run(load_forecast=_load())
        assert repo.run(load_forecast=_load(de=()))[0] == 0
        assert repo.run(load_forecast=_load(nl=("load_actual",), de=()))[0] == 1

    def test_price_sources(self, repo):
        repo.run(energy_price_forecast=_prices())
        assert repo.run(energy_price_forecast=_prices(("entsoe",)))[0] == 0
        assert repo.run(energy_price_forecast=_prices(("elspot",)))[0] == 1
        empty = _prices()
        empty["data"]["entsoe"]["data"] = {}
        assert repo.run(energy_price_forecast=empty)[0] == 1

    def test_added_renamed_or_retyped_blocks_and_is_named(self, repo):
        repo.run(gas_flows=_gas())
        code, out, _ = repo.run(gas_flows=_gas(net={TS: 1.0}))
        assert code == 1 and "gas_flows.json: data/net is new" in out
        renamed = _gas(exit_gwh={TS: 2.0})
        del renamed["data"]["exit"]
        assert repo.run(gas_flows=renamed)[0] == 1
        retyped = _gas()
        retyped["data"]["exit"] = {TS: "2"}
        code, out, _ = repo.run(gas_flows=retyped)
        assert code == 1 and "data/exit changed type" in out
        assert repo.run(gas_flows=_gas())[0] == 0

    def test_a_break_hidden_behind_a_gap_blocks(self, repo):
        """The gap of day 2 must not become licence for a new shape on day 3."""
        repo.run(gas_flows=_gas())
        short = _gas()
        del short["data"]["exit"]
        assert repo.run(gas_flows=short)[0] == 0
        back_retyped = _gas()
        back_retyped["data"]["exit"] = {TS: "2"}
        assert repo.run(gas_flows=back_retyped)[0] == 1

    def test_version_bump_retires_a_field_for_good(self, repo):
        repo.run(gas_flows=_gas())
        short = _gas()
        del short["data"]["exit"]
        assert repo.run(version="2.5", gas_flows=short)[0] == 0
        code, _, note = repo.run(version="2.5", gas_flows=short)
        assert (code, note) == (0, "")
        assert repo.run(version="2.5", gas_flows=_gas())[0] == 1

    def test_a_gap_open_during_a_bump_can_still_recover(self, repo):
        """Review, 2027-01-02: the bump used to forget the gap, and its end then blocked."""
        gap = _load(de=("load_actual",))
        repo.run(load_forecast=_load(), gas_flows=_gas())
        assert repo.run(load_forecast=gap, gas_flows=_gas())[0] == 0
        new = _gas(net={TS: 1.0})
        del new["data"]["exit"]                                 # dropped on purpose
        assert repo.run(version="2.5", load_forecast=gap, gas_flows=new)[0] == 0
        _, _, note = repo.run(version="2.5", load_forecast=gap, gas_flows=new)
        assert note == "load_forecast.json: missing DE_LU/load_forecast (since 2027-01-02)"
        assert repo.run(version="2.5", load_forecast=_load(), gas_flows=new)[0] == 0
        assert repo.run(version="2.5", load_forecast=_load(), gas_flows=_gas())[0] == 1

    def test_a_bump_does_not_publish_without_the_essentials(self, repo):
        repo.run(energy_price_forecast=_prices())
        bad = _prices(("elspot",))
        assert repo.run(version="2.5", energy_price_forecast=bad)[0] == 1
        assert repo.run(version="2.5", energy_price_forecast=_prices())[0] == 0
        assert repo.run(version="2.5", energy_price_forecast=bad)[0] == 1

    def test_a_volatile_feed_warns_and_keeps_no_gaps(self, repo):
        repo.run(market_proxies=_gas())
        code, _, note = repo.run(market_proxies=_gas(net={TS: 1.0}))
        assert (code, note) == (0, "")
        assert repo.run(market_proxies=_gas())[0::2] == (0, "")

    def test_a_clean_day_ends_the_gap_on_record(self, repo):
        f = repo.path / "data" / KNOWN_SHAPES_FILENAME
        for payload, open_gaps in ((_load(), 0), (_load(de=()), 1), (_load(), 0)):
            repo.run(load_forecast=payload)
            assert len(json.loads(f.read_text())["feeds"]["load_forecast.json"]["missing"]) == open_gaps

    def test_a_blocked_day_leaves_the_known_shapes_alone(self, repo):
        repo.run(gas_flows=_gas())
        f = repo.path / "data" / KNOWN_SHAPES_FILENAME
        before = f.read_text()
        repo.run(gas_flows=_gas(net={TS: 1.0}))
        assert f.read_text() == before

    def test_a_check_by_hand_writes_nothing(self, repo):
        repo.run(gas_flows=_gas(), record=False)
        f = repo.path / "data" / KNOWN_SHAPES_FILENAME
        assert not f.exists()
        repo.run(gas_flows=_gas())
        before = f.read_text()
        short = _gas()
        del short["data"]["exit"]
        repo.run(gas_flows=short, record=False)
        assert f.read_text() == before

    def test_a_break_in_a_feed_back_from_absence_blocks(self, repo):
        repo.run(gas_flows=_gas(), load_forecast=_load())
        assert repo.run(load_forecast=_load())[0] == 0
        assert repo.run(load_forecast=_load(), gas_flows=_gas(net={TS: 1.0}))[0] == 1

    def test_a_feed_absent_for_a_day_is_remembered(self, repo):
        both = dict(gas_flows=_gas(), load_forecast=_load())
        repo.run(**both)
        assert repo.run(load_forecast=_load())[0] == 0
        known = json.loads((repo.path / "data" / KNOWN_SHAPES_FILENAME).read_text())
        assert "gas_flows.json" in known["feeds"]


class TestCompare:
    def test_collector_quality_issues_are_not_a_shape(self):
        noisy = _gas()
        noisy["metadata"]["collector_quality_issues"] = [{"check": "x"}]
        v = compare(compute_shape_signature(_gas()), compute_shape_signature(noisy))
        assert not v["missing"] and not v["breaks"]

    def test_empty_list_is_a_gap_not_a_type_change(self):
        v = compare(compute_shape_signature({"a": [1.0]}), compute_shape_signature({"a": []}))
        assert v["missing"] == ["a"] and not v["breaks"]

    def test_essential_covers_parents_not_neighbours(self):
        f = "load_forecast.json"
        assert essential_missing(f, ["data/NL"]) and essential_missing(f, ["data"])
        assert essential_missing(f, [""])
        assert not essential_missing(f, ["data/NL/load_forecast_week", "data/DE_LU", "data/N"])

    def test_essential_paths_exist_in_what_is_published(self):
        """A renamed path would make the block silently dead."""
        known = json.loads((REPO_ROOT / "data" / KNOWN_SHAPES_FILENAME).read_text())["feeds"]
        for feed, paths in ESSENTIAL_PATHS.items():
            sig = known[feed]["shape_signature"]
            for path in paths:
                node = sig
                for key in path.split("/"):
                    while node.get("_kind") == "timestamp_map":
                        node = node["value_shape"]
                    node = node["keys"][key]
                assert node


def test_compare_does_not_change_its_input():
    a, b = compute_shape_signature(_load()), compute_shape_signature(_load(de=()))
    a0, b0 = copy.deepcopy(a), copy.deepcopy(b)
    compare(a, b)
    assert (a, b) == (a0, b0)
