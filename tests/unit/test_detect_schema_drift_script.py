"""
End-to-end tests for `scripts/detect_schema_drift.py` (issue #27 Layer A).

Drives the CLI via subprocess against a temp-dir mini-repo so the git-show
mechanism is exercised exactly as it will be in CI.

File: tests/unit/test_detect_schema_drift_script.py
Created: 2026-06-07
"""

import json
import os
import subprocess
import sys
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parent.parent.parent
SCRIPT = REPO_ROOT / "scripts" / "detect_schema_drift.py"

# Import the script as a module so its pure helpers (e.g.
# _partition_within_feed_drift) and constants can be unit-tested directly,
# alongside the subprocess CLI tests below. scripts/ is not a package, so
# load it by file path.
import importlib.util  # noqa: E402

_spec = importlib.util.spec_from_file_location("detect_schema_drift", SCRIPT)
detect_schema_drift = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(detect_schema_drift)


def _git(args, cwd):
    """Run a git command in a temp repo, raising on failure."""
    env = os.environ.copy()
    env["GIT_AUTHOR_NAME"] = "test"
    env["GIT_AUTHOR_EMAIL"] = "test@example.com"
    env["GIT_COMMITTER_NAME"] = "test"
    env["GIT_COMMITTER_EMAIL"] = "test@example.com"
    subprocess.run(
        ["git"] + args, cwd=cwd, check=True, env=env,
        capture_output=True, text=True,
    )


def _make_repo_with_two_sidecars(tmp_path: Path, prev: dict, curr: dict) -> Path:
    """Init a git repo with two commits.

    Layout:
      HEAD~1 → commits the `prev` sidecar (CI's "previous run").
      HEAD   → commits the `curr` sidecar (CI's "this run") AND the working
               tree matches HEAD (the script reads the working tree, but
               the script's diff target is `HEAD~1`).
    """
    repo = tmp_path / "repo"
    (repo / "data").mkdir(parents=True)
    # Also need scripts/ and utils/ for the script's imports to resolve.
    import shutil
    shutil.copytree(REPO_ROOT / "scripts", repo / "scripts")
    shutil.copytree(REPO_ROOT / "utils", repo / "utils")

    sidecar = repo / "data" / "_shape_signatures.json"

    _git(["init"], cwd=repo)
    sidecar.write_text(json.dumps(prev))
    _git(["add", "."], cwd=repo)
    _git(["commit", "-m", "previous run"], cwd=repo)

    sidecar.write_text(json.dumps(curr))
    _git(["add", "data/_shape_signatures.json"], cwd=repo)
    # --allow-empty so the helper still works when prev == curr (the
    # no-drift test case has identical sidecars across both commits).
    _git(["commit", "--allow-empty", "-m", "current run"], cwd=repo)

    return repo


def _run_script(repo: Path, *extra_args: str) -> subprocess.CompletedProcess:
    return subprocess.run(
        [sys.executable, str(repo / "scripts" / "detect_schema_drift.py"),
         *extra_args],
        cwd=repo, capture_output=True, text=True,
    )


def _feed(hash_val: str, sources=None, data_type="gas_storage"):
    return {
        "shape_hash": hash_val,
        "data_type": data_type,
        "sources": sources,
        "shape_signature": {},
    }


def _sidecar(version: str, feed_hashes: dict) -> dict:
    """Build a minimal sidecar payload mapping feed_name -> shape_hash."""
    return {
        "computed_at": "2026-06-14T16:00:00+00:00",
        "schema_version": version,
        "feeds": {name: _feed(h) for name, h in feed_hashes.items()},
    }


def _make_repo_with_commit_history(
    tmp_path: Path, committed: list, working: dict, copy_code: bool = True
) -> Path:
    """Init a git repo committing each sidecar in `committed` in order, then
    leave `working` as an uncommitted change to the sidecar (the script's
    "current" run). HEAD is the last committed sidecar; `--previous-ref HEAD~1`
    is the second-to-last. Used to exercise history-derived volatility, which
    needs more than two commits of shape history.
    """
    repo = tmp_path / "repo"
    (repo / "data").mkdir(parents=True)
    if copy_code:
        import shutil
        shutil.copytree(REPO_ROOT / "scripts", repo / "scripts")
        shutil.copytree(REPO_ROOT / "utils", repo / "utils")
    sidecar = repo / "data" / "_shape_signatures.json"
    _git(["init"], cwd=repo)
    for i, sc in enumerate(committed):
        sidecar.write_text(json.dumps(sc))
        _git(["add", "." if i == 0 else "data/_shape_signatures.json"], cwd=repo)
        _git(["commit", "--allow-empty", "-m", f"commit {i}"], cwd=repo)
    sidecar.write_text(json.dumps(working))  # uncommitted "current" run
    return repo


class TestEndToEnd:
    def test_no_drift_exits_0(self, tmp_path):
        sidecar = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("abc")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, sidecar, sidecar)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "No schema drift detected" in result.stdout

    def test_drift_without_version_bump_exits_1(self, tmp_path):
        """The danger case CI must catch."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("old")},
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",  # SAME — but shape changed
            "feeds": {"gas_storage.json": _feed("new")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout + result.stderr
        assert "without a schema_version bump" in result.stdout
        assert "::error::" in result.stdout

    def test_drift_with_version_bump_exits_0(self, tmp_path):
        """Shape change accompanied by a proper version bump is expected."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.2",
            "feeds": {"gas_storage.json": _feed("old")},
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",  # BUMPED — properly versioned
            "feeds": {"gas_storage.json": _feed("new")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "properly versioned" in result.stdout

    def test_warn_only_never_fails(self, tmp_path):
        """`--warn-only` is the initial bedding-in mode."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("old")},
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",  # NO bump but shape changed
            "feeds": {"gas_storage.json": _feed("new")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo, "--warn-only")
        assert result.returncode == 0, result.stdout + result.stderr
        assert "::warning::" in result.stdout
        assert "warn-only mode" in result.stdout

    def test_first_run_no_previous_sidecar_exits_0(self, tmp_path):
        """Initialisation: no previous sidecar at HEAD~1 → exit 0 cleanly."""
        # Build a repo where the sidecar exists ONLY in the current working tree,
        # not in any commit.
        repo = tmp_path / "repo"
        (repo / "data").mkdir(parents=True)
        import shutil
        shutil.copytree(REPO_ROOT / "scripts", repo / "scripts")
        shutil.copytree(REPO_ROOT / "utils", repo / "utils")
        # Initial commit — no sidecar
        _git(["init"], cwd=repo)
        (repo / "data" / ".keep").write_text("")
        _git(["add", "."], cwd=repo)
        _git(["commit", "-m", "initial empty"], cwd=repo)
        # Now write the sidecar for the first time
        (repo / "data" / "_shape_signatures.json").write_text(json.dumps({
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("abc")},
        }))
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "initialising baseline" in result.stdout

    def test_missing_current_sidecar_exits_2(self, tmp_path):
        """Misconfigured run — sidecar missing entirely."""
        repo = tmp_path / "repo"
        (repo / "data").mkdir(parents=True)
        import shutil
        shutil.copytree(REPO_ROOT / "scripts", repo / "scripts")
        shutil.copytree(REPO_ROOT / "utils", repo / "utils")
        _git(["init"], cwd=repo)
        (repo / "data" / ".keep").write_text("")
        _git(["add", "."], cwd=repo)
        _git(["commit", "-m", "initial"], cwd=repo)
        # No sidecar at all
        result = _run_script(repo)
        assert result.returncode == 2, result.stdout + result.stderr
        assert "::error::Sidecar file not found" in result.stderr

    def test_feeds_added_only_exits_0_with_warning(self, tmp_path):
        """Catalog drift (a collector recovers from a transient miss in the
        baseline) is operational, not a schema event. Must NOT fail in
        fail-mode — that would block the 2026-06-21 fail-mode flip on the
        first transiently-recovered collector."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("abc")},
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",  # NO bump
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "air_quality_buurt.json": _feed("xyz"),  # recovered from baseline miss
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Catalog drift" in result.stdout
        assert "air_quality_buurt.json" in result.stdout
        assert "::warning::" in result.stdout
        assert "::error::" not in result.stdout

    def test_feeds_removed_only_exits_0_with_warning(self, tmp_path):
        """A collector retirement (or persistent failure) shows up as
        feeds_removed. Operational, not schema."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "retired_feed.json": _feed("def"),
            },
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",  # NO bump
            "feeds": {"gas_storage.json": _feed("abc")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Catalog drift" in result.stdout
        assert "retired_feed.json" in result.stdout
        assert "::warning::" in result.stdout
        assert "::error::" not in result.stdout

    def test_within_feed_change_plus_catalog_drift_still_fails(self, tmp_path):
        """Mixed case: a within-feed shape change AND a catalog change.
        The shape change still dominates and fail-mode must trip."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("old")},
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",  # NO bump
            "feeds": {
                "gas_storage.json": _feed("new"),  # shape changed
                "air_quality_buurt.json": _feed("xyz"),  # also added
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout + result.stderr
        assert "Within-feed shape drift" in result.stdout
        assert "::error::" in result.stdout

    def test_critical_feed_removal_exits_1_in_catalog_path(self, tmp_path):
        """Security audit M2: a critical feed disappearing must fail CI
        even though catalog-only drift normally exits 0. Prevents silent
        retirement (CWE-693) when the upstream completeness tripwire and
        DATASET_MISSING_SEVERITY ever drift apart."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "energy_price_forecast.json": _feed("def"),  # CRITICAL
            },
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("abc")},  # critical removed
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout + result.stderr
        assert "Critical feed(s) removed" in result.stdout
        assert "energy_price_forecast.json" in result.stdout

    def test_non_critical_feed_removal_exits_0(self, tmp_path):
        """A non-critical removed feed still exits 0 — the upgrade is
        scoped to the curated CRITICAL_FEEDS set only."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "air_quality_buurt.json": _feed("xyz"),
            },
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("abc")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Catalog drift" in result.stdout
        assert "Critical feed(s) removed" not in result.stdout

    def test_graced_weather_feed_removal_exits_0(self, tmp_path):
        """#72: a graced feed leaves the sidecar; that must not block the rest."""
        gone = "weather_forecast_multi_location.json"
        prev = {"computed_at": "2026-12-27T18:00:00+00:00", "schema_version": "2.4",
                "feeds": {"gas_storage.json": _feed("abc"), gone: _feed("xyz")}}
        curr = {"computed_at": "2026-12-28T18:00:00+00:00", "schema_version": "2.4",
                "feeds": {"gas_storage.json": _feed("abc")}}
        result = _run_script(_make_repo_with_two_sidecars(tmp_path, prev, curr))
        assert result.returncode == 0, result.stdout + result.stderr
        assert gone in result.stdout and "Critical feed(s) removed" not in result.stdout

    def test_no_graced_feed_is_critical(self):
        """#72: the drift gate would block the run the grace exists to publish."""
        from utils.data_quality import PRESENT_EMPTY_GRACE_FEEDS
        graced = {f"{name}.json" for name in PRESENT_EMPTY_GRACE_FEEDS}
        assert graced and graced.isdisjoint(detect_schema_drift.CRITICAL_FEEDS)

    def test_warn_only_keeps_catalog_summary_alongside_shape_alert(self, tmp_path):
        """opus M4: when both within-feed and catalog drift occur in
        warn-only mode, both summaries must surface — previously the
        catalog summary was lost."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {"gas_storage.json": _feed("old")},
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "gas_storage.json": _feed("new"),         # shape changed
                "air_quality_buurt.json": _feed("xyz"),   # also added
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo, "--warn-only")
        assert result.returncode == 0, result.stdout + result.stderr
        assert "Within-feed shape drift" in result.stdout
        assert "Catalog drift" in result.stdout
        assert "air_quality_buurt.json" in result.stdout

    def test_volatile_feed_within_change_exits_0_with_warning(self, tmp_path):
        """The 2026-06-13 false positive: air_quality_buurt's data block is
        keyed by the RIVM station/pollutant set, which legitimately varies
        day-to-day. A within-feed shape change on a VOLATILE_SHAPE_FEEDS feed
        warns but must NOT fail CI."""
        prev = {
            "computed_at": "2026-06-12T16:00:00+00:00",
            "schema_version": "2.4",
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "air_quality_buurt.json": _feed("b343fc99"),  # 1 station that day
            },
        }
        curr = {
            "computed_at": "2026-06-13T16:00:00+00:00",
            "schema_version": "2.4",  # NO bump — station came back online
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "air_quality_buurt.json": _feed("c30a221a"),  # 2 stations again
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        # Pin the exact volatile-warning message, not loose substrings, and
        # confirm it is the ONLY warning emitted (no stray catalog warning).
        assert (
            "Within-feed shape drift on 1 volatile feed(s) "
            "(air_quality_buurt.json)" in result.stdout
        )
        assert "::error::" not in result.stdout
        assert result.stdout.count("::warning::") == 1
        # Guard the specific "::warning::None" regression (catalog_msg is None
        # on a volatile-only run). Narrower than a blanket "None" check, which
        # the summary can legitimately print for a None hash/data_type.
        assert "::warning::None" not in result.stdout

    def test_volatile_change_plus_enforced_change_still_fails(self, tmp_path):
        """A volatile feed changing does NOT mask a real shape break on a
        non-volatile feed in the same run — the enforced change still trips
        fail-mode."""
        prev = {
            "computed_at": "2026-06-12T16:00:00+00:00",
            "schema_version": "2.4",
            "feeds": {
                "gas_storage.json": _feed("old"),
                "air_quality_buurt.json": _feed("b343fc99"),
            },
        }
        curr = {
            "computed_at": "2026-06-13T16:00:00+00:00",
            "schema_version": "2.4",  # NO bump
            "feeds": {
                "gas_storage.json": _feed("new"),            # enforced shape change
                "air_quality_buurt.json": _feed("c30a221a"),  # volatile churn
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout + result.stderr
        assert "::error::" in result.stdout
        assert "without a schema_version bump" in result.stdout
        # The volatile feed is still surfaced as a warning alongside the error.
        assert "volatile feed(s)" in result.stdout

    def test_volatile_change_plus_catalog_drift_exits_0_with_both_warnings(self, tmp_path):
        """Volatile within-feed churn co-occurring with catalog drift (a new
        non-critical feed appears) must still exit 0, surfacing BOTH the
        volatile warning and the catalog-drift warning — exercises the
        catalog_msg path when there is no enforced change."""
        prev = {
            "computed_at": "2026-06-12T16:00:00+00:00",
            "schema_version": "2.4",
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "air_quality_buurt.json": _feed("b343fc99"),
            },
        }
        curr = {
            "computed_at": "2026-06-13T16:00:00+00:00",
            "schema_version": "2.4",  # NO bump
            "feeds": {
                "gas_storage.json": _feed("abc"),
                "air_quality_buurt.json": _feed("c30a221a"),  # volatile churn
                "nordic_hydro.json": _feed("new"),            # catalog: feed added
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout + result.stderr
        assert "volatile feed(s)" in result.stdout
        assert "Catalog drift" in result.stdout
        assert "nordic_hydro.json" in result.stdout
        assert "::error::" not in result.stdout
        assert "::warning::None" not in result.stdout

    def test_volatile_only_under_warn_only_exits_0(self, tmp_path):
        """Volatile-only drift under --warn-only behaves identically to the
        default mode: exit 0 with the volatile warning, no error, no stray
        None."""
        prev = {
            "computed_at": "2026-06-12T16:00:00+00:00",
            "schema_version": "2.4",
            "feeds": {"air_quality_buurt.json": _feed("b343fc99")},
        }
        curr = {
            "computed_at": "2026-06-13T16:00:00+00:00",
            "schema_version": "2.4",
            "feeds": {"air_quality_buurt.json": _feed("c30a221a")},
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo, "--warn-only")
        assert result.returncode == 0, result.stdout + result.stderr
        assert "volatile feed(s)" in result.stdout
        assert "::error::" not in result.stdout
        assert "::warning::None" not in result.stdout

    def test_combined_feed_source_diff_surfaced(self, tmp_path):
        """A combined wrap that loses a per-collector source is visible
        in the summary output."""
        prev = {
            "computed_at": "2026-06-06T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "energy_price_forecast.json": _feed(
                    "old",
                    sources=["entsoe", "entsoe_de", "energy_zero", "epex"],
                    data_type="combined",
                ),
            },
        }
        curr = {
            "computed_at": "2026-06-07T16:00:00+00:00",
            "schema_version": "2.3",
            "feeds": {
                "energy_price_forecast.json": _feed(
                    "new",
                    sources=["entsoe", "entsoe_de", "energy_zero"],  # epex dropped
                    data_type="combined",
                ),
            },
        }
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout + result.stderr
        assert "epex" in result.stdout  # dropped source visible
        assert "- collectors:" in result.stdout


class TestPartitionHelper:
    """Direct unit tests for _partition_within_feed_drift and the set
    invariants. These reach the multi-feed split that the subprocess CLI
    tests can't exercise with only one production volatile feed."""

    @staticmethod
    def _c(name):
        return {"feed": name, "previous_hash": "a", "current_hash": "b"}

    def test_multiple_volatile_feeds_all_partition_to_volatile(self):
        changed = [self._c("air_quality_buurt.json"), self._c("weather_buurt.json")]
        volatile, enforced = detect_schema_drift._partition_within_feed_drift(
            changed,
            volatile_feeds=frozenset(
                {"air_quality_buurt.json", "weather_buurt.json"}
            ),
        )
        assert [c["feed"] for c in volatile] == [
            "air_quality_buurt.json",
            "weather_buurt.json",
        ]
        assert enforced == []

    def test_mixed_volatile_and_enforced_split(self):
        changed = [self._c("air_quality_buurt.json"), self._c("gas_storage.json")]
        volatile, enforced = detect_schema_drift._partition_within_feed_drift(
            changed, volatile_feeds=frozenset({"air_quality_buurt.json"})
        )
        assert [c["feed"] for c in volatile] == ["air_quality_buurt.json"]
        assert [c["feed"] for c in enforced] == ["gas_storage.json"]

    def test_production_volatile_set_is_pinned(self):
        """Pin the exact curated production set so any addition/removal is a
        deliberate, reviewed change. Each entry is a confirmed data-driven
        false-positive source (see VOLATILE_SHAPE_FEEDS comment)."""
        assert detect_schema_drift.VOLATILE_SHAPE_FEEDS == frozenset({
            "air_quality_buurt.json",   # RIVM station/pollutant key churn (06-13)
            "cross_border_flows.json",  # per-hour border key churn (06-14)
            "calendar_features.json",   # upcoming_holidays empty<->populated (06-14)
        })

    def test_default_volatile_set_partitions_all_production_feeds(self):
        """With no explicit set, the helper uses the production
        VOLATILE_SHAPE_FEEDS — every member partitions to volatile, and a
        non-member partitions to enforced."""
        changed = [self._c(f) for f in sorted(detect_schema_drift.VOLATILE_SHAPE_FEEDS)]
        changed.append(self._c("gas_storage.json"))  # non-volatile control
        volatile, enforced = detect_schema_drift._partition_within_feed_drift(changed)
        assert set(c["feed"] for c in volatile) == set(
            detect_schema_drift.VOLATILE_SHAPE_FEEDS
        )
        assert [c["feed"] for c in enforced] == ["gas_storage.json"]

    def test_critical_and_volatile_sets_are_disjoint(self):
        """A feed must never be both critical and volatile (contradictory
        signals). The module also asserts this at import time."""
        assert detect_schema_drift.CRITICAL_FEEDS.isdisjoint(
            detect_schema_drift.VOLATILE_SHAPE_FEEDS
        )


class TestDeriveVolatileFeeds:
    """Unit tests for the history-derived volatility classifier — the
    self-maintaining mechanism that replaces hand-editing the allowlist."""

    def test_feed_with_two_hashes_same_version_is_volatile(self, tmp_path):
        """A feed that shows >1 shape_hash at the SAME schema_version in
        committed history is data-driven churn → volatile. A feed constant
        across history is not."""
        committed = [
            _sidecar("2.4", {"flapper.json": "A", "steady.json": "S"}),
            _sidecar("2.4", {"flapper.json": "B", "steady.json": "S"}),
            _sidecar("2.4", {"flapper.json": "A", "steady.json": "S"}),
        ]
        repo = _make_repo_with_commit_history(
            tmp_path, committed, committed[-1], copy_code=False
        )
        derived = detect_schema_drift.derive_volatile_feeds(
            "data/_shape_signatures.json", "HEAD", 10, repo_root=repo
        )
        assert "flapper.json" in derived
        assert "steady.json" not in derived

    def test_versioned_change_is_not_volatile(self, tmp_path):
        """A feed whose hash changed ACROSS a schema_version bump is a
        legitimate versioned migration, not churn — must NOT be classified
        volatile (else it would mask a later real break)."""
        committed = [
            _sidecar("2.3", {"migrated.json": "old"}),
            _sidecar("2.4", {"migrated.json": "new"}),  # changed WITH bump
        ]
        repo = _make_repo_with_commit_history(
            tmp_path, committed, committed[-1], copy_code=False
        )
        derived = detect_schema_drift.derive_volatile_feeds(
            "data/_shape_signatures.json", "HEAD", 10, repo_root=repo
        )
        assert "migrated.json" not in derived

    def test_git_failure_degrades_to_empty_set(self, tmp_path):
        """A non-repo directory (git failure) returns an empty set rather
        than raising — caller falls back to the declared set."""
        plain = tmp_path / "notarepo"
        plain.mkdir()
        derived = detect_schema_drift.derive_volatile_feeds(
            "data/_shape_signatures.json", "HEAD", 10, repo_root=plain
        )
        assert derived == frozenset()


class TestHistoryDerivedEndToEnd:
    """End-to-end: the script auto-classifies a history-volatile feed via the
    CLI without it being in the declared VOLATILE_SHAPE_FEEDS."""

    def test_history_volatile_undeclared_feed_warns(self, tmp_path):
        """A feed NOT in VOLATILE_SHAPE_FEEDS that wobbled in committed history
        is auto-derived volatile → drift warns, exit 0."""
        base = lambda h: _sidecar("2.4", {"flapper.json": h, "steady.json": "S"})
        # flapper shows both A and B in history (c0,c1) → derived volatile.
        committed = [base("A"), base("B"), base("A"), base("A")]
        working = base("B")  # current run: flapper A->B vs HEAD~1
        repo = _make_repo_with_commit_history(tmp_path, committed, working)
        result = _run_script(repo)  # default --previous-ref HEAD~1
        assert result.returncode == 0, result.stdout + result.stderr
        assert "flapper.json" in result.stdout
        assert "Auto-classified" in result.stdout
        assert "::error::" not in result.stdout

    def test_history_stable_feed_real_break_still_fails(self, tmp_path):
        """A feed constant across all history that suddenly changes is a real
        break, not churn → enforced, exit 1 (derivation must not mask it)."""
        base = lambda h: _sidecar("2.4", {"newcomer.json": h, "steady.json": "S"})
        committed = [base("X"), base("X"), base("X"), base("X")]
        working = base("Y")  # newcomer X->Y, never varied before
        repo = _make_repo_with_commit_history(tmp_path, committed, working)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout + result.stderr
        assert "newcomer.json" in result.stdout
        assert "::error::" in result.stdout

    def test_volatility_window_zero_disables_derivation(self, tmp_path):
        """--volatility-window 0 turns off history derivation; a feed volatile
        only by history (not declared) then fails as an enforced change."""
        base = lambda h: _sidecar("2.4", {"flapper.json": h, "steady.json": "S"})
        committed = [base("A"), base("B"), base("A"), base("A")]
        working = base("B")
        repo = _make_repo_with_commit_history(tmp_path, committed, working)
        result = _run_script(repo, "--volatility-window", "0")
        assert result.returncode == 1, result.stdout + result.stderr
        assert "::error::" in result.stdout


# --- Member drift: a location/source dropping out of one feed ---------------
#
# 2026-08-14: `Elsweide_Arnhem_NL` exhausted its Open-Meteo retries and dropped
# from both buurt feeds in one run. The data block's key set changed, the
# tripwire read it as an unversioned shape break, and the publish of 18 healthy
# feeds was aborted. These tests pin the downgrade AND its narrowness.

from utils.shape_signature import compute_shape_signature  # noqa: E402


def _buurt_payload(members):
    return {
        "metadata": {
            "data_type": "weather_forecast",
            "location_count": len(members),
            "locations": list(members),
        },
        "data": {
            name: {"2026-08-14T00:00:00+02:00": {"temperature_2m": 18.4,
                                                 "cloud_cover": 55.0}}
            for name in members
        },
    }


def _sig_feed(payload, hash_val, data_type="weather_forecast"):
    """A sidecar feed entry carrying a REAL shape_signature."""
    return {
        "shape_hash": hash_val,
        "data_type": data_type,
        "sources": None,
        "shape_signature": compute_shape_signature(payload),
    }


def _sidecar_with_feeds(version, feeds):
    return {
        "computed_at": "2026-08-14T16:45:36+00:00",
        "schema_version": version,
        "feeds": feeds,
    }


BOTH = ["Elsweide_Arnhem_NL", "Elderveld_Arnhem_NL"]
ONE = ["Elderveld_Arnhem_NL"]


class TestMemberDriftEndToEnd:
    def test_dropped_location_exits_0_with_warning(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(ONE), "h2"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0
        assert "::warning::" in result.stdout
        assert "Elsweide_Arnhem_NL" in result.stdout      # names what dropped
        assert "[member-drift]" in result.stdout          # tagged in summary
        assert "::error::" not in result.stdout

    def test_recovered_location_exits_0(self, tmp_path):
        """Symmetric: the baseline was the degraded shape, the member returns."""
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(ONE), "h2"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0
        assert "members recovered" in result.stdout

    def test_surviving_member_field_change_still_exits_1(self, tmp_path):
        """The narrowness that makes the downgrade safe: a member dropping out
        AND the survivor losing a field is a real break, not member drift."""
        broken = _buurt_payload(ONE)
        for record in broken["data"]["Elderveld_Arnhem_NL"].values():
            del record["cloud_cover"]
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(broken, "h3"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1
        assert "::error::" in result.stdout

    def test_critical_feed_member_dropout_still_exits_1(self, tmp_path):
        """CRITICAL_FEEDS are never downgraded — same carve-out as derived
        volatility. Augur depends on these; a vanished member is severe."""
        assert "load_forecast.json" in detect_schema_drift.CRITICAL_FEEDS
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_buurt_payload(ONE), "h2"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1
        assert "::error::" in result.stdout

    def test_member_drift_plus_real_break_still_exits_1(self, tmp_path):
        """A downgraded feed must not mask an enforced one in the same run."""
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
            "gas_storage.json": _feed("g1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(ONE), "h2"),
            "gas_storage.json": _feed("g2"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1
        assert "Within-feed shape drift on 1 feed(s)" in result.stdout

    def test_the_2026_08_14_regression(self, tmp_path):
        """Both buurt feeds losing the same location in one run — the exact
        shape of the run that blocked the 2026-08-14 publish."""
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(
                _buurt_payload(BOTH), "0965ed96fb3058ab238d42bf109f8bff"),
            "solar_forecast_buurt.json": _sig_feed(
                _buurt_payload(BOTH), "49a96e1dee4d3b61387fc2baa842a8e4"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(
                _buurt_payload(ONE), "6c0768270ce3b5ecb48050e33e923f4a"),
            "solar_forecast_buurt.json": _sig_feed(
                _buurt_payload(ONE), "85b2a352000b0a7d86ae9f4aa12c16b0"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, (
            "the 2026-08-14 publish-blocking run must now pass:\n"
            + result.stdout
        )


class TestPartitionMemberDrift:
    """Direct tests for the pure partition helper."""

    def _sidecars(self):
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(ONE), "h2"),
        })
        return prev, curr

    def test_splits_member_drift_from_enforced(self):
        prev, curr = self._sidecars()
        changed = [{"feed": "weather_forecast_buurt.json"},
                   {"feed": "gas_storage.json"}]
        member, enforced = detect_schema_drift._partition_member_drift(
            changed, prev, curr
        )
        assert [c["feed"] for c in member] == ["weather_forecast_buurt.json"]
        assert [c["feed"] for c in enforced] == ["gas_storage.json"]
        assert member[0]["member_drift"]["removed"] == ["Elsweide_Arnhem_NL"]

    def test_protected_feed_never_downgraded(self):
        prev, curr = self._sidecars()
        changed = [{"feed": "weather_forecast_buurt.json"}]
        member, enforced = detect_schema_drift._partition_member_drift(
            changed, prev, curr,
            protected=frozenset({"weather_forecast_buurt.json"}),
        )
        assert member == []
        assert [c["feed"] for c in enforced] == ["weather_forecast_buurt.json"]

    def test_feed_missing_from_a_sidecar_is_enforced(self):
        prev, curr = self._sidecars()
        changed = [{"feed": "not_present.json"}]
        member, enforced = detect_schema_drift._partition_member_drift(
            changed, prev, curr
        )
        assert member == []
        assert len(enforced) == 1


# --- The two blockers the /review-changes battery found in the first draft ---


def _field_keyed_payload(fields):
    """grid_imbalance-shaped: `data` keyed by FIELD name, not member name."""
    return {
        "metadata": {"data_type": "grid_imbalance"},
        "data": {
            name: {"2026-08-14T00:00:00+02:00":
                   "up" if name == "direction" else 1.5}
            for name in fields
        },
    }


def _write_observations(repo: Path, records):
    path = repo / "data" / "_shape_observations.jsonl"
    path.write_text("\n".join(json.dumps(r, sort_keys=True) for r in records) + "\n")


class TestFieldKeyedFeedsNeverDowngrade:
    """BLOCKER 1: the first draft downgraded ANY dict-keyed `data` block, so
    `grid_imbalance.json` silently dropping the `imbalance_price` field exited
    0 with a warning calling it a fetch failure."""

    def test_grid_imbalance_losing_a_field_exits_1(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "grid_imbalance.json": _sig_feed(
                _field_keyed_payload(
                    ["balance_delta", "direction", "imbalance_price"]),
                "h1", data_type="grid_imbalance"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "grid_imbalance.json": _sig_feed(
                _field_keyed_payload(["balance_delta", "direction"]),
                "h2", data_type="grid_imbalance"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout
        assert "::error::" in result.stdout
        assert "member-drift" not in result.stdout

    def test_undeclared_feed_is_never_eligible(self, tmp_path):
        """Even a perfectly member-shaped diff fails if the feed is not
        declared in MEMBER_MAPPED_FEEDS. The registry is the gate."""
        # A synthetic name rather than a real feed: this test is about the
        # registry being the gate, not about any particular feed's membership.
        # It used to use nordic_hydro.json, which nearly rotted on 2026-08-30
        # when that feed was evaluated for registration — a test of a gate
        # should not depend on which feeds happen to be behind it.
        undeclared = "not_a_declared_feed.json"
        assert undeclared not in detect_schema_drift.MEMBER_MAPPED_FEEDS
        prev = _sidecar_with_feeds("2.4", {
            undeclared: _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            undeclared: _sig_feed(_buurt_payload(ONE), "h2"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout

    def test_registries_are_disjoint_where_required(self):
        assert detect_schema_drift.MEMBER_MAPPED_FEEDS.isdisjoint(
            detect_schema_drift.VOLATILE_SHAPE_FEEDS)


class TestVolatilityDoesNotPreemptMemberDrift:
    """BLOCKER 2: the buurt feeds self-promote to derived-volatile from the
    observation log the moment they drift once, and volatility used to be
    partitioned first — so the blunt rule ignored their hash outright and the
    precise rule became unreachable on the feeds it was written for.

    `_make_repo_with_two_sidecars` writes no observation log, so the earlier
    tests never engage this path. Production has 80+ records.
    """

    def _log_with_prior_churn(self):
        """12 prior records; weather_forecast_buurt shows two hashes at 2.4 —
        enough for derive_volatile_feeds to call it volatile."""
        recs = []
        for i in range(11):
            recs.append({
                "observed_at": f"2026-08-{i + 1:02d}T16:00:00+00:00",
                "schema_version": "2.4",
                "feeds": {"weather_forecast_buurt.json": "h1",
                          "gas_storage.json": "g1"},
            })
        recs.append({
            "observed_at": "2026-08-13T16:00:00+00:00",
            "schema_version": "2.4",
            "feeds": {"weather_forecast_buurt.json": "h2",   # the churn
                      "gas_storage.json": "g1"},
        })
        return recs

    def test_member_mapped_feed_is_not_auto_volatile(self, tmp_path):
        """A real break on a feed the log would call volatile must still fail,
        because MEMBER_MAPPED_FEEDS are subtracted from derived volatility."""
        broken = _buurt_payload(ONE)
        for record in broken["data"]["Elderveld_Arnhem_NL"].values():
            del record["cloud_cover"]
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(broken, "h3"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        _write_observations(repo, self._log_with_prior_churn())
        result = _run_script(repo)
        assert result.returncode == 1, (
            "derived volatility must not excuse a real break on a "
            "member-mapped feed:\n" + result.stdout
        )
        assert "[volatile]" not in result.stdout

    def test_dropout_still_reports_as_member_drift_not_volatile(self, tmp_path):
        """The precise verdict must win: named members, not a vague
        'volatile feed' warning."""
        prev = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(BOTH), "h1"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "weather_forecast_buurt.json": _sig_feed(_buurt_payload(ONE), "h2"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        _write_observations(repo, self._log_with_prior_churn())
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout
        assert "[member-drift]" in result.stdout
        assert "Elsweide_Arnhem_NL" in result.stdout
        assert "[volatile]" not in result.stdout


# --- Diagnostic-key churn is not drift (#45 / hypothesis-log H7) ------------

QUALITY_ISSUES = [{
    "check_name": "field_completeness",
    "severity": "warning",
    "message": "actual load (A67) was requested but 1 of 2 published zone(s) "
               "carry none — load_actual and forecast_error are absent for: DE_LU",
    "details": {"missing_fields": ["load_actual", "forecast_error"],
                "zones_without_actual": ["DE_LU"],
                "zones_published": ["NL", "DE_LU"]},
}]


def _load_payload(*, actual_zones=("NL", "DE_LU"), issues=False):
    """`load_forecast`-shaped: envelope + zone-keyed timestamp maps.

    `actual_zones` are the zones carrying load_actual/forecast_error. On
    2026-09-20 ENTSO-E published no A67 actual load for DE_LU anywhere in the
    window, so those two fields left DE_LU's merged value_shape entirely.
    """
    meta = {"data_type": "load_forecast", "units": "MW",
            "country_codes": ["NL", "DE_LU"]}
    if issues:
        meta["collector_quality_issues"] = QUALITY_ISSUES

    def records(zone):
        point = {"load_forecast": 12500.0}
        if zone in actual_zones:
            point["load_actual"] = 12300.0
            point["forecast_error"] = 200.0
        return {"2026-09-20T00:00:00+02:00": point}

    return {"metadata": meta,
            "data": {z: records(z) for z in ("NL", "DE_LU")}}


class TestPartitionDiagnosticOnly:
    """Direct tests for the pure partition helper."""

    def _sidecars(self, prev_payload, curr_payload,
                  feed="load_forecast.json", data_type="load_forecast"):
        prev = _sidecar_with_feeds("2.4", {
            feed: _sig_feed(prev_payload, "h1", data_type)})
        curr = _sidecar_with_feeds("2.4", {
            feed: _sig_feed(curr_payload, "h2", data_type)})
        return prev, curr

    def test_quality_issue_arriving_alone_is_excused(self):
        prev, curr = self._sidecars(_load_payload(),
                                    _load_payload(issues=True))
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "load_forecast.json"}], prev, curr
        )
        assert [c["feed"] for c in diag] == ["load_forecast.json"]
        assert remaining == []

    def test_quality_issue_leaving_on_recovery_is_excused(self):
        """Symmetric: the baseline advanced on a degraded run, so the healthy
        run that follows drops the key and flips the hash back."""
        prev, curr = self._sidecars(_load_payload(issues=True),
                                    _load_payload())
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "load_forecast.json"}], prev, curr
        )
        assert [c["feed"] for c in diag] == ["load_forecast.json"]

    def test_field_loss_under_the_quality_issue_is_still_enforced(self):
        """The 2026-09-20 failure itself. The prune buys a legible diff, not
        a pass: DE_LU's vanished actuals survive it and are not excused HERE
        (field drift may excuse them later in main(), since #79)."""
        prev, curr = self._sidecars(
            _load_payload(),
            _load_payload(actual_zones=("NL",), issues=True),
        )
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "load_forecast.json"}], prev, curr
        )
        assert diag == []
        assert [c["feed"] for c in remaining] == ["load_forecast.json"]

    def test_critical_feed_is_excused_too(self):
        """Unlike volatility and member drift, this partition has no
        `protected` carve-out — the key is not part of ANY feed's contract."""
        assert "load_forecast.json" in detect_schema_drift.CRITICAL_FEEDS
        prev, curr = self._sidecars(_load_payload(),
                                    _load_payload(issues=True))
        diag, _ = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "load_forecast.json"}], prev, curr
        )
        assert [c["feed"] for c in diag] == ["load_forecast.json"]

    def test_equal_signatures_without_the_key_are_not_excused(self):
        """A sidecar whose hash and signature disagree is corrupt, not
        degraded. In production an equal signature means an equal hash, so
        this pair can never arise from a real run."""
        prev, curr = self._sidecars(_load_payload(), _load_payload())
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "load_forecast.json"}], prev, curr
        )
        assert diag == []
        assert [c["feed"] for c in remaining] == ["load_forecast.json"]

    def test_feed_without_a_signature_is_not_excused(self):
        prev = _sidecar_with_feeds("2.4", {"load_forecast.json": _feed("h1")})
        curr = _sidecar_with_feeds("2.4", {"load_forecast.json": _feed("h2")})
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "load_forecast.json"}], prev, curr
        )
        assert diag == []
        assert len(remaining) == 1


class TestDiagnosticOnlyEndToEnd:
    def test_quality_issue_alone_exits_0_with_a_notice(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(), "h1",
                                            "load_forecast")})
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(issues=True), "h2",
                                            "load_forecast")})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout
        assert "::error::" not in result.stdout
        assert "collector_quality_issues" in result.stdout      # named, not silent
        assert "load_forecast.json" in result.stdout
        # Accounted for, not dropped: the feed moves to the unchanged side.
        assert "feeds unchanged: 1" in result.stdout
        assert "feeds CHANGED:  (none)" in result.stdout

    def test_field_loss_under_the_key_is_field_drift_not_diagnostic(self, tmp_path):
        """The prune must not launder a real field loss as diagnostic churn.
        Since #79 (2026-12-08) one zone losing fields its sibling still carries
        is excused as FIELD drift — named and tagged — never as diagnostic-only."""
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(), "h1",
                                            "load_forecast")})
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(
                _load_payload(actual_zones=("NL",), issues=True), "h2",
                "load_forecast")})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout
        assert "load_forecast.json [field-drift]" in result.stdout
        assert "[diagnostic-only]" not in result.stdout

    def test_field_loss_from_every_zone_under_the_key_still_exits_1(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(), "h1",
                                            "load_forecast")})
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(
                _load_payload(actual_zones=(), issues=True), "h2",
                "load_forecast")})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout
        assert "Within-feed shape drift" in result.stdout


def _wind_payload(*, issues=False):
    """`wind_forecast`-shaped: a COMBINED feed whose per-source metadata sits
    INSIDE the data block, at `data.<source>.metadata`.

    This is the shape the one-node prune could not reach, and therefore the
    whole justification for `prune_diagnostic_keys` being recursive. Reviewed
    2026-09-21: the recursion was pinned only by synthetic unit tests on the
    prune itself, so a prune that walked `dict` nodes and nothing else passed
    every partition test. Exercised here through the partition and the script.
    """
    meta = {"data_type": "entsoe_wind", "units": "MW"}
    if issues:
        meta["collector_quality_issues"] = QUALITY_ISSUES
    return {
        "metadata": {"data_type": "combined", "sources": ["entsoe_wind_generation"]},
        "data": {"entsoe_wind_generation": {
            "metadata": meta,
            "data": {"2026-09-20T00:00:00+02:00": {"wind_onshore": 1200.0}},
        }},
    }


class TestDiagnosticOnlyNestedEnvelope:
    def test_nested_quality_issue_is_excused_through_the_partition(self):
        prev = _sidecar_with_feeds("2.4", {
            "wind_forecast.json": _sig_feed(_wind_payload(), "h1", "combined")})
        curr = _sidecar_with_feeds("2.4", {
            "wind_forecast.json": _sig_feed(_wind_payload(issues=True), "h2",
                                            "combined")})
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "wind_forecast.json"}], prev, curr
        )
        assert [c["feed"] for c in diag] == ["wind_forecast.json"], (
            "a diagnostic key inside the data block must be pruned too — "
            "this is the case the one-node prune could not reach"
        )
        assert remaining == []

    def test_nested_field_loss_under_the_key_is_still_enforced(self):
        broken = _wind_payload(issues=True)
        del broken["data"]["entsoe_wind_generation"]["data"][
            "2026-09-20T00:00:00+02:00"]["wind_onshore"]
        broken["data"]["entsoe_wind_generation"]["data"][
            "2026-09-20T00:00:00+02:00"]["other"] = 1.0
        prev = _sidecar_with_feeds("2.4", {
            "wind_forecast.json": _sig_feed(_wind_payload(), "h1", "combined")})
        curr = _sidecar_with_feeds("2.4", {
            "wind_forecast.json": _sig_feed(broken, "h2", "combined")})
        diag, remaining = detect_schema_drift._partition_diagnostic_only(
            [{"feed": "wind_forecast.json"}], prev, curr
        )
        assert diag == []
        assert [c["feed"] for c in remaining] == ["wind_forecast.json"]


class TestDiagnosticOnlyAlongsideCatalogDrift:
    """The clean-pass at the top of main() is SKIPPED when a feed was added or
    removed, so an excused feed then falls through to the catalog branch. That
    path was untested (review 2026-09-21)."""

    def test_excused_feed_plus_removed_feed_warns_and_exits_0(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(), "h1",
                                            "load_forecast"),
            "air_quality_buurt.json": _sig_feed(_buurt_payload(BOTH), "h9"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(issues=True), "h2",
                                            "load_forecast"),
        })
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout
        assert "Catalog drift" in result.stdout
        assert "collector_quality_issues" in result.stdout
        assert "::error::" not in result.stdout

    def test_excused_feed_does_not_mask_a_removed_critical_feed(self, tmp_path):
        """A removed CRITICAL_FEED still exits 1 on the same run."""
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(), "h1",
                                            "load_forecast"),
            "energy_price_forecast.json": _sig_feed(_load_payload(), "h9",
                                                    "energy_price"),
        })
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _sig_feed(_load_payload(issues=True), "h2",
                                            "load_forecast"),
        })
        assert "energy_price_forecast.json" in detect_schema_drift.CRITICAL_FEEDS
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout
        assert "Critical feed(s) removed" in result.stdout


_LF_FIXTURE = json.loads((REPO_ROOT / "tests" / "fixtures"
                          / "load_forecast_field_drift.json").read_text())


def _lf_feed(key):
    entry = _LF_FIXTURE[key]
    return {"shape_hash": entry["hash"], "data_type": "load_forecast",
            "sources": None, "shape_signature": entry["signature"]}


class TestFieldDriftEndToEnd:
    """#79 on the real incident signatures, through the CLI."""

    @pytest.mark.parametrize("incident,member", [
        ("incident_2026_09_20_de_lu", "DE_LU"),
        ("incident_2026_11_17_nl", "NL"),
    ])
    def test_incident_now_exits_0_with_a_named_warning(self, tmp_path, incident, member):
        assert "load_forecast.json" in detect_schema_drift.CRITICAL_FEEDS
        prev = _sidecar_with_feeds("2.4", {"load_forecast.json": _lf_feed("baseline")})
        curr = _sidecar_with_feeds("2.4", {"load_forecast.json": _lf_feed(incident)})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout
        assert "load_forecast.json [field-drift]" in result.stdout
        assert f"::warning::load_forecast.json: {member} dropped" in result.stdout
        assert "::error::" not in result.stdout

    @pytest.mark.parametrize("incident,expect", [
        ("incident_2026_11_17_nl", "load_forecast.json: NL dropped forecast_error (still carried by DE_LU)"),
        ("baseline", ""),
    ])
    def test_verdict_reaches_the_step_output(self, tmp_path, incident, expect):
        """The excuse must leave the step log: the workflow's alert step reads
        this output (end-to-end review, 2026-12-08)."""
        prev = _sidecar_with_feeds("2.4", {"load_forecast.json": _lf_feed("baseline")})
        curr_feed = _lf_feed(incident)
        if incident == "baseline":
            curr_feed = {**curr_feed, "shape_hash": "other"}   # changed hash, same shape
        curr = _sidecar_with_feeds("2.4", {"load_forecast.json": curr_feed})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        out = tmp_path / "gh_output"
        out.write_text("")
        result = subprocess.run(
            [sys.executable, str(repo / "scripts" / "detect_schema_drift.py")],
            cwd=repo, capture_output=True, text=True,
            env={**os.environ, "GITHUB_OUTPUT": str(out)})
        written = out.read_text()
        if expect:
            assert result.returncode == 0, result.stdout
            assert f"field_drift={expect}\n" == written
        else:
            assert "field_drift=" not in written or written.endswith("field_drift=\n")

    def test_recovery_exits_0(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _lf_feed("incident_2026_11_17_nl")})
        curr = _sidecar_with_feeds("2.4", {"load_forecast.json": _lf_feed("baseline")})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 0, result.stdout
        assert "NL restored forecast_error" in result.stdout

    def test_field_drift_does_not_mask_a_real_break(self, tmp_path):
        prev = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _lf_feed("baseline"),
            "gas_storage.json": _feed("g1")})
        curr = _sidecar_with_feeds("2.4", {
            "load_forecast.json": _lf_feed("incident_2026_11_17_nl"),
            "gas_storage.json": _feed("g2")})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1
        assert "Within-feed shape drift on 1 feed(s)" in result.stdout

    def test_losing_the_field_augur_reads_still_exits_1(self, tmp_path):
        """Adversarial lens, 2026-12-08: the critical-feed exception covers the
        actuals only. NL losing `load_forecast` itself must still fail."""
        curr_sig = json.loads(json.dumps(_LF_FIXTURE["baseline"]["signature"]))
        del curr_sig["keys"]["data"]["keys"]["NL"]["value_shape"]["keys"]["load_forecast"]
        prev = _sidecar_with_feeds("2.4", {"load_forecast.json": _lf_feed("baseline")})
        curr = _sidecar_with_feeds("2.4", {"load_forecast.json": {
            **_lf_feed("baseline"), "shape_hash": "h2", "shape_signature": curr_sig}})
        repo = _make_repo_with_two_sidecars(tmp_path, prev, curr)
        result = _run_script(repo)
        assert result.returncode == 1, result.stdout
        assert "[field-drift]" not in result.stdout


class TestGermanLoadForecastLoss:
    """Slot 2027-01-01: ENTSO-E had no DE_LU load forecast, and every feed was
    blocked. Jeroen, 2027-01-01: DE_LU may lose it, NL may not."""

    @staticmethod
    def _without(*zones, fields=("load_forecast", "forecast_error")):
        feed = json.loads(json.dumps(_lf_feed("baseline")))
        for zone in zones:
            shape = feed["shape_signature"]["keys"]["data"]["keys"][zone]["value_shape"]
            for f in fields:
                del shape["keys"][f]
        return {**feed, "shape_hash": "without-" + "-".join(zones)}

    def _run(self, tmp_path, prev, curr):
        repo = _make_repo_with_two_sidecars(
            tmp_path,
            _sidecar_with_feeds("2.4", {"load_forecast.json": prev}),
            _sidecar_with_feeds("2.4", {"load_forecast.json": curr}))
        return _run_script(repo)

    def test_de_lu_loss_warns(self, tmp_path):
        result = self._run(tmp_path, _lf_feed("baseline"), self._without("DE_LU"))
        assert result.returncode == 0, result.stdout
        assert "load_forecast.json: DE_LU dropped forecast_error, load_forecast" in result.stdout

    def test_de_lu_recovery_warns(self, tmp_path):
        result = self._run(tmp_path, self._without("DE_LU"), _lf_feed("baseline"))
        assert result.returncode == 0, result.stdout
        assert "DE_LU restored" in result.stdout

    @pytest.mark.parametrize("still_missing", [
        ("forecast_error",), ("forecast_error", "load_actual")])
    def test_partial_recovery_warns(self, tmp_path, still_missing):
        """A blocked run never advances the baseline, so blocking here would
        block every feed daily until DE_LU is whole again."""
        result = self._run(tmp_path, self._without("DE_LU"),
                           {**self._without("DE_LU", fields=still_missing),
                            "shape_hash": "partly-back"})
        assert result.returncode == 0, result.stdout

    def test_nl_loss_during_partial_recovery_still_exits_1(self, tmp_path):
        curr = self._without("DE_LU", fields=("forecast_error",))
        nl = curr["shape_signature"]["keys"]["data"]["keys"]["NL"]["value_shape"]["keys"]
        del nl["load_forecast"]
        curr["shape_hash"] = "nl-lost-it-too"
        result = self._run(tmp_path, self._without("DE_LU"), curr)
        assert result.returncode == 1, result.stdout

    def test_nl_loss_still_exits_1(self, tmp_path):
        result = self._run(tmp_path, _lf_feed("baseline"), self._without("NL"))
        assert result.returncode == 1, result.stdout

    def test_nl_loss_after_de_lu_loss_still_exits_1(self, tmp_path):
        """The second bad day: DE_LU's reduced shape is now the baseline."""
        result = self._run(tmp_path, self._without("DE_LU"), self._without("DE_LU", "NL"))
        assert result.returncode == 1, result.stdout

    def test_loss_in_both_zones_still_exits_1(self, tmp_path):
        result = self._run(tmp_path, _lf_feed("baseline"), self._without("DE_LU", "NL"))
        assert result.returncode == 1, result.stdout


class TestPartitionFieldDriftScope:
    """Guarantee + adversarial lenses, 2026-12-08: no critical feed but the
    excepted one is downgraded, and there only for the excepted fields."""

    @staticmethod
    def _two_locations(fields_a):
        def payload(fa):
            rec = lambda fs: {"2026-12-08T00:00:00+01:00": {f: 1.0 for f in fs}}
            return {"metadata": {"data_type": "weather_forecast"},
                    "data": {"A": rec(fa), "B": rec(("temperature", "wind_speed"))}}
        return compute_shape_signature(payload(fields_a))

    def _run(self, feed, prev_sig, curr_sig):
        prev = {"feeds": {feed: {"shape_signature": prev_sig}}}
        curr = {"feeds": {feed: {"shape_signature": curr_sig}}}
        return detect_schema_drift._partition_field_drift(
            [{"feed": feed}], prev, curr)

    def test_other_critical_feed_is_not_downgraded(self):
        feed = "generation_forecast.json"
        assert feed in detect_schema_drift.CRITICAL_FEEDS
        assert feed not in detect_schema_drift.FIELD_DRIFT_CRITICAL_EXCEPTIONS
        full = self._two_locations(("temperature", "wind_speed"))
        short = self._two_locations(("temperature",))
        field, enforced = self._run(feed, full, short)
        assert not field and len(enforced) == 1

    def test_same_drift_on_a_non_critical_feed_is_downgraded(self):
        full = self._two_locations(("temperature", "wind_speed"))
        short = self._two_locations(("temperature",))
        field, enforced = self._run("solar_forecast.json", full, short)
        assert len(field) == 1 and not enforced

    def test_excepted_critical_feed_with_excepted_fields_is_downgraded(self):
        field, enforced = self._run(
            "load_forecast.json",
            _LF_FIXTURE["baseline"]["signature"],
            _LF_FIXTURE["incident_2026_09_20_de_lu"]["signature"])
        assert len(field) == 1 and not enforced


_GM_FIXTURE = json.loads((REPO_ROOT / "tests" / "fixtures"
                          / "generation_mix_field_drift.json").read_text())
_GM = "generation_mix.json"


from utils.shape_signature import signature_hash  # noqa: E402


class TestPerFieldDriftGenerationMix:
    """2026-12-26: DE_LU lost `solar_actual` for one run and every feed lost the
    day. No two generation_mix zones share a field set, so the #79 rule could not
    excuse it."""

    @staticmethod
    def _gm(signature):
        return {"shape_hash": signature_hash(signature), "data_type": "generation_by_type",
                "sources": None, "shape_signature": signature}

    @staticmethod
    def _without(zones_fields):
        sig = json.loads(json.dumps(_GM_FIXTURE["baseline"]["signature"]))
        for zone, fields in zones_fields.items():
            for f in fields:
                del sig["keys"]["data"]["keys"][zone]["value_shape"]["keys"][f]
        return sig

    def _gate(self, tmp_path, prev_sig, curr_sig):
        repo = _make_repo_with_two_sidecars(
            tmp_path,
            _sidecar_with_feeds("2.4", {_GM: self._gm(prev_sig)}),
            _sidecar_with_feeds("2.4", {_GM: self._gm(curr_sig)}))
        return _run_script(repo)

    def test_fixture_is_the_recorded_incident(self):
        for key, start in (("baseline", "766039f6"), ("incident_2026_12_26_de_lu", "9a778c32")):
            entry = _GM_FIXTURE[key]
            assert signature_hash(entry["signature"]) == entry["hash"]
            assert entry["hash"].startswith(start)

    def test_incident_warns_and_publishes(self, tmp_path):
        result = self._gate(tmp_path, _GM_FIXTURE["baseline"]["signature"],
                            _GM_FIXTURE["incident_2026_12_26_de_lu"]["signature"])
        assert result.returncode == 0, result.stdout
        assert f"::warning::{_GM}: DE_LU dropped solar_actual" in result.stdout

    def test_recovery_publishes(self, tmp_path):
        result = self._gate(tmp_path, _GM_FIXTURE["incident_2026_12_26_de_lu"]["signature"],
                            _GM_FIXTURE["baseline"]["signature"])
        assert result.returncode == 0, result.stdout
        assert "DE_LU restored solar_actual" in result.stdout

    @pytest.mark.parametrize("lost", [
        {"NL": ["solar_actual"], "DE_LU": ["solar_actual"], "BE": ["solar_actual"]},
        {"BE": ["nuclear_availability"]},                    # only BE has it
        {"BE": ["nuclear_actual", "nuclear_availability"]},  # one of the two has no sibling
    ])
    def test_field_no_other_zone_carries_still_fails(self, tmp_path, lost):
        result = self._gate(tmp_path, _GM_FIXTURE["baseline"]["signature"], self._without(lost))
        assert result.returncode == 1, result.stdout

    @pytest.mark.parametrize("before,after,expect", [
        # one zone regains a field and loses another in the same run
        ({"DE_LU": ["solar_actual"]}, {"DE_LU": ["wind_offshore_actual"]},
         "DE_LU dropped wind_offshore_actual; DE_LU restored solar_actual"),
        # two zones lose different fields; NL changed but still carries coal
        ({}, {"DE_LU": ["fossil_hard_coal_actual"], "NL": ["solar_actual"]},
         "still carried: fossil_hard_coal_actual by NL; solar_actual by BE, DE_LU"),
        # BE never had coal, so it must not be named as a carrier
        ({}, {"DE_LU": ["fossil_hard_coal_actual"]},
         "still carried: fossil_hard_coal_actual by NL)"),
    ])
    def test_mixed_losses_warn_and_name_the_real_carriers(self, tmp_path, before, after, expect):
        result = self._gate(tmp_path, self._without(before), self._without(after))
        assert result.returncode == 0, result.stdout
        assert expect in result.stdout

    def test_field_lost_by_both_zones_that_had_it_fails(self, tmp_path):
        """BE never had coal, so NL and DE_LU losing it together loses it everywhere."""
        result = self._gate(tmp_path, self._without({}), self._without(
            {"NL": ["fossil_hard_coal_actual"], "DE_LU": ["fossil_hard_coal_actual"]}))
        assert result.returncode == 1, result.stdout

    def test_new_field_in_every_zone_at_once_fails(self, tmp_path):
        """A real schema addition: the zones must not vouch for each other."""
        curr = self._without({})
        for zone in curr["keys"]["data"]["keys"].values():
            zone["value_shape"]["keys"]["biomass_actual"] = "float"
        result = self._gate(tmp_path, self._without({}), curr)
        assert result.returncode == 1, result.stdout

    def test_field_retyped_in_the_sibling_does_not_count(self):
        prev = self._without({})
        prev["keys"]["data"]["keys"]["NL"]["value_shape"]["keys"]["solar_actual"] = "str"
        prev["keys"]["data"]["keys"]["BE"]["value_shape"]["keys"]["solar_actual"] = "str"
        curr = json.loads(json.dumps(prev))
        del curr["keys"]["data"]["keys"]["DE_LU"]["value_shape"]["keys"]["solar_actual"]
        field, enforced = detect_schema_drift._partition_field_drift(
            [{"feed": _GM}], {"feeds": {_GM: {"shape_signature": prev}}},
            {"feeds": {_GM: {"shape_signature": curr}}})
        assert not field and len(enforced) == 1

    def test_other_feeds_keep_the_full_shape_rule(self):
        name = "generation_forecast_x.json"
        field, enforced = detect_schema_drift._partition_field_drift(
            [{"feed": name}],
            {"feeds": {name: {"shape_signature": _GM_FIXTURE["baseline"]["signature"]}}},
            {"feeds": {name: {"shape_signature":
                              _GM_FIXTURE["incident_2026_12_26_de_lu"]["signature"]}}})
        assert not field and len(enforced) == 1

    def test_unexcused_break_blocks_once_not_every_run(self, monkeypatch):
        """A blocked run never advances the baseline. Derived volatility is what ends
        the block, so this feed must stay eligible for it (Jeroen, 2026-12-27)."""
        prev = {"schema_version": "2.4", "feeds": {
            _GM: self._gm(_GM_FIXTURE["baseline"]["signature"])}}
        curr = {"schema_version": "2.4", "feeds": {
            _GM: self._gm(self._without({"BE": ["nuclear_availability"]}))}}
        monkeypatch.setattr(detect_schema_drift, "_load_current_sidecar", lambda *a: curr)
        monkeypatch.setattr(detect_schema_drift, "_load_previous_sidecar", lambda *a: prev)
        monkeypatch.setattr(sys, "argv", ["detect_schema_drift.py"])
        for derived, code in ((frozenset(), 1), (frozenset({_GM}), 0)):
            monkeypatch.setattr(detect_schema_drift, "derive_volatile_feeds",
                                lambda *a, _d=derived, **k: _d)
            assert detect_schema_drift.main() == code
