"""Holes inside a series, and value limits for feeds that had none (2026-12-28)."""
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from utils.data_quality import (DATA_TYPE_RANGE_MAP, EXPECTED_DATA_TYPE, FIELD_RANGES_BY_TYPE,
                                VALUE_RANGES, validate_dataset, validate_series_gaps)
from utils.data_types import EnhancedDataSet

AMS = ZoneInfo('Europe/Amsterdam')


def _stamps(day=(2026, 12, 26), hours=24, step=60):
    start = datetime(*day, tzinfo=AMS).astimezone(timezone.utc)
    return [(start + timedelta(minutes=m)).astimezone(AMS).isoformat()
            for m in range(0, hours * 60, step)]


def _checks(name, data):
    report = validate_dataset(EnhancedDataSet(
        metadata={'data_type': EXPECTED_DATA_TYPE[name], 'source': 'test'}, data=data), name)
    return {i.check_name for i in report.issues}


def test_complete_series_has_no_gap():
    assert validate_series_gaps({t: 1.0 for t in _stamps()}) == []


@pytest.mark.parametrize('gone, fires', [(2, False), (3, True)])
def test_threshold_is_ten_percent(gone, fires):
    stamps = _stamps()
    data = {t: 1.0 for i, t in enumerate(stamps) if not 5 <= i < 5 + gone}
    assert bool(validate_series_gaps(data)) is fires  # 2/24 = 8%, 3/24 = 12.5%


@pytest.mark.parametrize('day, hours', [((2026, 10, 25), 25), ((2026, 3, 29), 23)])
def test_clock_change_is_not_a_gap(day, hours):
    stamps = _stamps(day, hours, step=15)
    assert len(stamps) == hours * 4 == len(set(stamps))
    assert validate_series_gaps({t: 1.0 for t in stamps}) == []


def test_names_only_the_field_with_the_hole_in_a_nested_feed():
    stamps = _stamps()
    data = {'solar': {'actual': {t: {'a': 1.0, 'b': 1.0} for t in stamps}},
            'wind': {'actual': {t: {'a': 1.0} for t in stamps}}}
    for t in stamps[6:12]:
        del data['solar']['actual'][t]['b']
    (issue,) = validate_series_gaps(data)
    assert issue.details == {'judged': 3, 'missing_share': {'solar/actual/b': 0.25}}


def test_null_counts_as_missing():
    data = {t: {'x': 1.0} for t in _stamps()}
    for t in _stamps()[6:12]:
        data[t]['x'] = None
    assert validate_series_gaps(data)


def test_daily_series_and_derived_net_are_left_out():
    weekdays = [f'2026-12-{d:02d}' for d in range(1, 29) if d % 7 not in (5, 6)]
    assert validate_series_gaps({d: 1.0 for d in weekdays}) == []
    flows = {t: {'NL→NO': 0.0, **({} if 6 <= i < 14 else {'NL_NO_net': 5.0})}
             for i, t in enumerate(_stamps())}
    assert validate_series_gaps(flows) == []


def test_one_way_flow_is_not_a_hole_but_a_silent_border_is():
    stamps = _stamps()
    one_way = {t: {'NL→GB': 900.0, **({} if 6 <= i < 16 else {'GB→NL': 0.0})}
               for i, t in enumerate(stamps)}
    assert validate_series_gaps({'flows': one_way}) == []
    silent = {t: ({'NL→BE': 1.0} if 6 <= i < 16 else {'NL→BE': 1.0, 'NL→GB': 9.0, 'GB→NL': 0.0})
              for i, t in enumerate(stamps)}
    (issue,) = validate_series_gaps({'flows': silent})
    assert set(issue.details['missing_share']) == {'flows/NL→GB', 'flows/GB→NL'}


def test_a_very_large_hole_does_not_go_silent():
    stamps = _stamps()
    assert validate_series_gaps({t: 1.0 for i, t in enumerate(stamps) if not 4 <= i < 20})


def test_nan_counts_as_missing():
    assert validate_series_gaps({t: float('nan') if 6 <= i < 12 else 1.0
                                 for i, t in enumerate(_stamps())})


def test_gap_reaches_the_dataset_report():
    stamps = _stamps(hours=48)
    assert 'series_gaps' in _checks('entsoe', {t: 50.0 for i, t in enumerate(stamps)
                                               if not 10 <= i < 20})


def _ts(record):
    return {t: dict(record) for t in _stamps()}


RANGE_CASES = [
    ('ned_production', lambda k: {'solar': {'forecast': _ts({'capacity_kw': 5e6 * k}),
                                            'actual': _ts({'capacity_kw': 5e6})}}),
    ('ned_forecast_extended', lambda k: {'load': _ts({'volume_kwh': 1.2e7 * k})}),
    ('offshore_wind', lambda k: {'Borssele_NL': _ts({'wind_speed_80m': 12.0 * k})}),
    ('air_quality_buurt', lambda k: {'Elderveld_Arnhem_NL': _ts({'PM25': 12.0 * k})}),
    ('gas_flows', lambda k: _ts({'entry_total_gwh': 1700.0 * k, 'entry_points': 316})),
    ('market_history', lambda k: {'gas_ttf': {
        'metadata': {'units': 'EUR/MWh', 'points': 9999},
        'data': {f'2026-12-{d:02d}': 40.0 * k for d in range(1, 29)}}}),
    ('market_proxies', lambda k: {'gas': {'ticker': 'UNG', 'price': 10.0 * k, 'volume': 10872672,
                                          'history': {'2026-12-24': 10.0}}}),
]


@pytest.mark.parametrize('name, build', RANGE_CASES, ids=[c[0] for c in RANGE_CASES])
def test_unit_error_is_caught_and_normal_data_is_not(name, build):
    assert 'value_range' not in _checks(name, build(1))
    assert 'value_range' in _checks(name, build(1000))


def test_every_pinned_feed_has_a_value_check():
    """A feed without one passed every wrong value until 2026-12-28 (six feeds)."""
    without = {n for n, t in EXPECTED_DATA_TYPE.items()
               if DATA_TYPE_RANGE_MAP.get(t) not in {**FIELD_RANGES_BY_TYPE, **VALUE_RANGES}}
    assert without == set()


def test_european_gas_total_is_out_of_range():
    """The total published until 2026-12-28 (#110) passed the old limit."""
    assert 'value_range' in _checks('gas_flows', _ts({'entry_total_gwh': 21000.0, 'entry_points': 316}))


def test_stuck_no2_is_reported():
    assert 'stuck_series' in _checks('air_quality_buurt', {'Elderveld_Arnhem_NL': _ts({'NO2': 20.0})})
