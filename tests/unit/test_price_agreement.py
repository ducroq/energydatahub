"""ENTSO-E vs Elspot day-ahead price agreement, through the pipeline quality report."""

from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

import pytest

from utils.data_quality import (
    PRICE_AGREEMENT_TOL_EUR_MWH,
    issue_keys,
    persistent_issues,
    update_issue_streaks,
    validate_pipeline,
)
from utils.data_types import EnhancedDataSet

AMSTERDAM = ZoneInfo('Europe/Amsterdam')
# 2026-10-25 local: 25 hours, two distinct local 02:00 hours.
START = datetime(2026, 10, 24, 22, tzinfo=timezone.utc)
HOURS = [START + timedelta(hours=i) for i in range(25)]
CHECK = 'day_ahead_price_agreement'


def price_dataset(name, hours=HOURS, bump=None, offset=0.0):
    """Hourly prices, keyed in Amsterdam local time like the collectors publish."""
    bump = bump or {}
    data = {}
    for i, hour in enumerate(hours):
        price = -80.0 + i + offset + bump.get(i, 0.0)
        data[hour.astimezone(AMSTERDAM).isoformat()] = price
    metadata = {
        'data_type': 'energy_price',
        'source': name,
        'country_code': 'NL',
        'market': 'day-ahead',
        'units': 'EUR/MWh',
        'end_time': hours[-1].astimezone(AMSTERDAM).isoformat(),
    }
    if name == 'energy_zero':
        metadata.update(market='retail', units='EUR/kWh (incl. VAT)')
    return EnhancedDataSet(metadata=metadata, data=data)


def agreement_issues(report):
    return {
        ds.dataset_name: issue
        for ds in report.dataset_reports
        for issue in ds.issues
        if issue.check_name == CHECK
    }


def test_equal_hour_prices_pass_across_dst_and_other_feeds_are_ignored():
    report = validate_pipeline({
        'entsoe': price_dataset('entsoe'),
        'elspot': price_dataset('elspot', offset=PRICE_AGREEMENT_TOL_EUR_MWH),  # at tolerance: passes
        'epex': price_dataset('epex', offset=200),
        'energy_zero': price_dataset('energy_zero', offset=300),
    })
    assert agreement_issues(report) == {}


@pytest.mark.parametrize('high', ['elspot', 'entsoe'])
def test_one_wrong_hour_warns_on_both_feeds_and_recurs(high):
    low = 'entsoe' if high == 'elspot' else 'elspot'
    report = validate_pipeline({
        high: price_dataset(high, bump={3: 5.0}),
        low: price_dataset(low),
    })
    issues = agreement_issues(report)
    assert set(issues) == {'entsoe', 'elspot'}
    hour3 = HOURS[3].astimezone(AMSTERDAM)
    for issue in issues.values():
        assert issue.severity.value == 'warning'  # warn only: never blocks a publish
        assert issue.details['shared_timestamps'] == 25
        assert issue.details['disagreeing_timestamps'] == 1
        first = issue.details['first_disagreement']
        assert first['timestamp'] == hour3.isoformat()
        assert first[high] - first[low] == pytest.approx(5.0)

    streaks = {}
    for date in ('2026-10-25', '2026-10-26', '2026-10-27'):
        streaks = update_issue_streaks(streaks, issue_keys(report.to_dict()), date)
    assert {i['key'] for i in persistent_issues(streaks) if i['key'].endswith(CHECK)} == {f'entsoe:{CHECK}', f'elspot:{CHECK}'}


@pytest.mark.parametrize('case', ['missing', 'disjoint', 'wrong_units', 'wrong_zone', 'wrong_market'])
def test_skips_when_nothing_comparable(case):
    elspot = price_dataset('elspot', offset=100)
    if case == 'missing':
        elspot = None
    elif case == 'disjoint':
        elspot = price_dataset('elspot', [h + timedelta(days=2) for h in HOURS], offset=100)
    elif case == 'wrong_units':
        elspot.metadata['units'] = 'EUR/kWh'
    elif case == 'wrong_zone':
        elspot.metadata['country_code'] = 'BE'
    else:
        elspot.metadata['market'] = 'intraday'
    report = validate_pipeline({'entsoe': price_dataset('entsoe'), 'elspot': elspot})
    assert agreement_issues(report) == {}
