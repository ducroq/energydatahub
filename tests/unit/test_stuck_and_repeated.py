"""Stuck series and repeated days (validate_stuck_or_repeated), and the previous-run loader."""
import json
import math
from datetime import datetime, timedelta, timezone

from utils.data_quality import Severity, validate_dataset, validate_stuck_or_repeated
from utils.data_types import EnhancedDataSet
from utils.previous_run import latest_run_before, load_run

T0 = datetime(2026, 12, 1, tzinfo=timezone.utc)


def _feed(first_day, days=1, field='temperature', value=lambda h: 8 + math.sin(h / 3.7) * 5):
    start = first_day * 24
    return {'NL': {(T0 + timedelta(hours=h)).isoformat(): {field: round(value(h), 3)}
                   for h in range(start, start + 24 * days)}}


def _names(issues):
    return [i.check_name for i in issues]


def test_normal_days_are_quiet():
    assert validate_stuck_or_repeated(_feed(1, 2), 'x', _feed(0, 2)) == []


def test_previous_run_under_new_dates_is_named():
    old = _feed(0, 3)
    moved = {'NL': {(datetime.fromisoformat(t) + timedelta(days=1)).isoformat(): r
                    for t, r in old['NL'].items()}}
    (issue,) = validate_stuck_or_repeated(moved, 'x', old)
    assert issue.check_name == 'repeated_day' and issue.severity is Severity.WARNING
    assert issue.details['days_back'] == {'NL/temperature': 1}
    assert validate_stuck_or_repeated(moved, 'x') == []   # nothing to compare with


def test_day_repeated_inside_one_feed():
    assert _names(validate_stuck_or_repeated(
        _feed(0, 2, value=lambda h: h % 24 + 1), 'x')) == ['repeated_day']


def test_stuck_value_and_stuck_zero():
    assert _names(validate_stuck_or_repeated(_feed(0, value=lambda h: 7.5), 'x')) == ['stuck_series']
    assert _names(validate_stuck_or_repeated(_feed(0, value=lambda h: 0), 'x')) == ['stuck_series']
    assert validate_stuck_or_repeated(_feed(0, field='precipitation', value=lambda h: 0), 'x') == []


def test_naturally_flat_is_quiet():
    assert validate_stuck_or_repeated(_feed(0, field='cloud_cover', value=lambda h: 100), 'x') == []
    assert validate_stuck_or_repeated(_feed(0, value=lambda h: 1), 'calendar_features') == []


def test_reaches_the_dataset_report():
    ds = EnhancedDataSet(metadata={'data_type': 'weather', 'source': 's'}, data=_feed(0, value=lambda h: 7.5))
    assert 'stuck_series' in _names(validate_dataset(ds, 'solar_forecast').issues)


def test_previous_run_is_from_an_earlier_day(tmp_path):
    for prefix in ('261225_183000', '261227_072736', '261227_183312', '261228_090000'):
        (tmp_path / f'{prefix}_load_forecast.json').write_text(
            json.dumps({'metadata': {}, 'data': {'at': 'run ' + prefix}}))
    (tmp_path / '261227_183312_wind_forecast.json').write_text(
        json.dumps({'data': {'entsoe_wind_generation': {'metadata': {}, 'data': {'a': 1}}}}))
    prefix = latest_run_before(tmp_path, datetime(2026, 12, 28))
    assert prefix == '261227_183312'
    run = load_run(tmp_path, prefix, None)
    assert run['load_forecast'].data == {'at': 'run ' + prefix} and run['wind_forecast'].data == {'a': 1}
    assert load_run(tmp_path, latest_run_before(tmp_path, datetime(2026, 1, 1)), None) == {}
