"""scripts/repair_genmix_nl.py: replace a published NL cell when it equals ENTSO-E's
Consumption value (2026-12-12), or when its whole series reads as Consumption (2026-12-13)."""

import importlib.util
from pathlib import Path

import pandas as pd

SCRIPT = Path(__file__).resolve().parents[2] / "scripts" / "repair_genmix_nl.py"
_spec = importlib.util.spec_from_file_location("repair_genmix_nl", SCRIPT)
repair = importlib.util.module_from_spec(_spec)
_spec.loader.exec_module(repair)

AGG, CONS = "Actual Aggregated", "Actual Consumption"


def frame(stamps, cols):
    idx = pd.DatetimeIndex([pd.Timestamp(t).tz_convert("UTC") for t in stamps])
    return pd.DataFrame(cols, index=idx)


def test_consumption_cell_is_replaced_by_aggregated():
    t = "2026-12-10T10:00:00+01:00"
    df = frame([t], {("Fossil Gas", AGG): [3389.0], ("Fossil Gas", CONS): [56.3]})
    assert repair.repair_cells({t: {"fossil_gas_actual": 56.3}}, df) == {(t, "fossil_gas_actual"): 3389.0}


def test_revised_and_correct_cells_are_left_alone():
    t = "2026-06-13T10:00:00+02:00"
    df = frame([t], {("Fossil Gas", AGG): [1150.0], ("Fossil Gas", CONS): [40.0],
                     ("Nuclear", AGG): [484.0], ("Nuclear", CONS): [0.0]})
    published = {t: {"fossil_gas_actual": 1198.0,   # an ordinary revision: matches neither
                     "nuclear_actual": 484.0}}      # already Aggregated
    assert repair.repair_cells(published, df) == {}


def test_absent_fields_are_not_added_and_missing_series_skip():
    t = "2026-12-10T10:00:00+01:00"
    df = frame([t], {("Wind Onshore", AGG): [884.0], ("Wind Onshore", CONS): [0.0],
                     ("Solar", AGG): [2.0]})          # no Consumption series for solar
    published = {t: {"solar_actual": 0.0}}           # wind not published at all
    assert repair.repair_cells(published, df) == {}


def test_dst_doubled_hour_matches_by_instant():
    a, b = "2026-10-25T02:00:00+02:00", "2026-10-25T02:00:00+01:00"
    df = frame([a, b], {("Nuclear", AGG): [480.0, 481.0], ("Nuclear", CONS): [0.0, 0.0]})
    fixes = repair.repair_cells({a: {"nuclear_actual": 0.0}, b: {"nuclear_actual": 0.0}}, df)
    assert fixes == {(a, "nuclear_actual"): 480.0, (b, "nuclear_actual"): 481.0}


def test_equal_series_are_a_no_op():
    t = "2026-12-10T03:00:00+01:00"   # night: onshore Aggregated and Consumption both 0
    df = frame([t], {("Wind Onshore", AGG): [0.0], ("Wind Onshore", CONS): [0.0]})
    assert repair.repair_cells({t: {"wind_onshore_actual": 0.0}}, df) == {}


def _day(n=96):
    return [f"2026-09-04T{h:02d}:{m:02d}:00+02:00" for h in range(24) for m in (0, 15, 30, 45)][:n]


def test_revised_consumption_series_is_replaced():
    """09-05 shape: every cell ~2-3 MW from today's Consumption, ~1400 MW from Aggregated."""
    stamps = _day()
    agg = [1400.0 + i for i in range(96)]
    cons = [66.0 + (i % 5) for i in range(96)]
    df = frame(stamps, {("Fossil Gas", AGG): agg, ("Fossil Gas", CONS): cons})
    published = {t: {"fossil_gas_actual": c + 2.5} for t, c in zip(stamps, cons)}   # revised by 2.5 MW
    fixes = repair.repair_cells(published, df)
    assert fixes == {(t, "fossil_gas_actual"): a for t, a in zip(stamps, agg)}


def test_revised_aggregated_series_is_left_alone():
    """03-27 shape: early Aggregated readings later revised up; nearer Consumption, but not near it."""
    stamps = _day()
    df = frame(stamps, {("Wind Onshore", AGG): [1250.0] * 96, ("Wind Onshore", CONS): [5.0] * 96})
    published = {t: {"wind_onshore_actual": 576.0} for t in stamps}   # 571 from Cons, 674 from Agg
    assert repair.repair_cells(published, df) == {}


def test_single_revised_cell_gets_no_series_verdict():
    t = "2026-09-04T00:00:00+02:00"
    df = frame([t], {("Fossil Gas", AGG): [1498.872], ("Fossil Gas", CONS): [65.883]})
    assert repair.repair_cells({t: {"fossil_gas_actual": 68.353}}, df) == {}


def test_close_series_are_not_judged_by_nearness():
    t = "2026-09-04T12:00:00+02:00"
    df = frame([t], {("Solar", AGG): [8.0], ("Solar", CONS): [1.0]})   # 7 MW apart: under SEPARATION_MW
    assert repair.repair_cells({t: {"solar_actual": 2.0}}, df) == {}


def test_correct_series_with_a_few_revised_readings_is_left_alone():
    """codex review: 84 readings equal Aggregated, 12 early ones revised since; all 12 nearer Cons."""
    stamps = _day()
    df = frame(stamps, {("Solar", AGG): [100.0] * 96, ("Solar", CONS): [0.0] * 96})
    published = {t: {"solar_actual": 5.0 if i < 12 else 100.0} for i, t in enumerate(stamps)}
    assert repair.repair_cells(published, df) == {}


def test_even_count_uses_the_true_median():
    """Six ratios 0.05 and six 0.13: median 0.09 < SERIES_RATIO, so the series qualifies."""
    stamps = _day(12)
    df = frame(stamps, {("Solar", AGG): [100.0] * 12, ("Solar", CONS): [0.0] * 12})
    published = {t: {"solar_actual": 5.0 if i < 6 else 13.0} for i, t in enumerate(stamps)}
    assert len(repair.repair_cells(published, df)) == 12


def test_close_cell_inside_a_consumption_series_is_left_alone():
    """codex review: 12 cells qualify the series; a 13th whose series are 7 MW apart is not judged."""
    stamps = _day(13)
    agg = [100.0] * 12 + [8.0]
    cons = [0.0] * 12 + [1.0]
    df = frame(stamps, {("Solar", AGG): agg, ("Solar", CONS): cons})
    published = {t: {"solar_actual": 2.0} for t in stamps}
    fixes = repair.repair_cells(published, df)
    assert (stamps[12], "solar_actual") not in fixes and len(fixes) == 12


def test_all_zero_row_is_replaced_whole():
    """#107 shape: every type published at 0, ENTSO-E has since filled in real values."""
    t = "2026-12-18T14:15:00+01:00"
    df = frame([t], {("Fossil Gas", AGG): [6011.0], ("Solar", AGG): [0.0]})
    assert repair.repair_zero_rows({t: {"fossil_gas_actual": 0.0, "solar_actual": 0.0}}, df) == {
        (t, "fossil_gas_actual"): 6011.0, (t, "solar_actual"): 0.0}


def test_row_with_one_real_value_is_not_a_zero_row():
    t = "2026-12-18T14:00:00+01:00"
    df = frame([t], {("Fossil Gas", AGG): [6011.0], ("Solar", AGG): [8.0]})
    assert repair.repair_zero_rows({t: {"fossil_gas_actual": 5900.0, "solar_actual": 0.0}}, df) == {}


def test_zero_row_stays_when_entsoe_is_incomplete_or_still_zero():
    a, b = "2026-12-18T14:15:00+01:00", "2026-12-18T14:30:00+01:00"
    df = frame([a, b], {("Fossil Gas", AGG): [6011.0, 0.0], ("Nuclear", AGG): [float("nan"), 0.0]})
    row = {"fossil_gas_actual": 0.0, "nuclear_actual": 0.0}
    assert repair.repair_zero_rows({a: dict(row), b: dict(row)}, df) == {}


def test_default_mode_never_half_repairs_a_zero_row(monkeypatch, tmp_path):
    """Consumption 0 matches the cell rule for gas, but nuclear has no value yet: leave the row."""
    import base64, json, sys
    t = "2026-12-18T14:15:00+01:00"
    (tmp_path / "data").mkdir()
    path = tmp_path / "data" / "261220_000000_generation_mix.json"
    path.write_text(json.dumps({"data": {"NL": {t: {"fossil_gas_actual": 0.0, "nuclear_actual": 0.0}}}}))
    before = path.read_text()
    df = frame([t], {("Fossil Gas", AGG): [6011.0], ("Fossil Gas", CONS): [0.0],
                     ("Nuclear", AGG): [float("nan")], ("Nuclear", CONS): [0.0]})
    key = base64.b64encode(b"k" * 32).decode()

    class Cfg:
        def get(self, *a): return key
        def getint(self, *a): return 0

    monkeypatch.setattr(repair, "PROJECT_DIR", str(tmp_path))
    monkeypatch.setattr(repair, "load_settings", lambda *a: Cfg())
    monkeypatch.setattr(repair, "load_secrets", lambda *a: Cfg())
    monkeypatch.setattr(repair, "fetch", lambda *a: df)
    monkeypatch.setattr(sys, "argv", ["repair"])
    assert repair.main() == 0
    assert path.read_text() == before
