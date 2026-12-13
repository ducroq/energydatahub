"""scripts/repair_genmix_nl.py: replace a published NL cell only when it equals
ENTSO-E's Consumption value and Aggregated differs (2026-12-12)."""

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


def test_revised_consumption_cell_is_replaced():
    """Measured 2026-09-04: published 68.353 = Consumption as served then; now 65.883."""
    t = "2026-09-04T00:00:00+02:00"
    df = frame([t], {("Fossil Gas", AGG): [1498.872], ("Fossil Gas", CONS): [65.883]})
    assert repair.repair_cells({t: {"fossil_gas_actual": 68.353}}, df) == {(t, "fossil_gas_actual"): 1498.872}


def test_close_series_are_not_judged_by_nearness():
    t = "2026-09-04T12:00:00+02:00"
    df = frame([t], {("Solar", AGG): [8.0], ("Solar", CONS): [1.0]})   # 7 MW apart: under SEPARATION_MW
    assert repair.repair_cells({t: {"solar_actual": 2.0}}, df) == {}
