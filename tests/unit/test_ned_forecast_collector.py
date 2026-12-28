"""NedForecastCollector: full horizon, honest partial failure, never a blocked publish."""
from datetime import datetime, timedelta, timezone
from itertools import combinations, product
from unittest.mock import Mock, patch
from zoneinfo import ZoneInfo

import aiohttp
import pytest

from collectors.ned_forecast import MIN_SERIES, SERIES, NedForecastCollector
from scripts.detect_schema_drift import MEMBER_MAPPED_FEEDS
from utils.data_quality import validate_dataset
from utils.shape_signature import classify_data_member_drift, compute_shape_signature

AMS = ZoneInfo('Europe/Amsterdam')
START = datetime(2026, 12, 28, tzinfo=AMS)
END = START + timedelta(days=10)
TYPE_ID = {ids['type']: name for name, ids in SERIES.items()}


def payload(hours=223, total=None):
    first = datetime(2026, 12, 27, 0, tzinfo=timezone.utc)  # a day before START, as asked
    members = [{
        'validfrom': (first + timedelta(hours=h)).isoformat(),
        'lastupdate': '2026-12-28T18:07:11+00:00',
        'capacity': 1000 + h, 'volume': 1000 + h, 'percentage': 0.5,
    } for h in range(hours)]
    return {'hydra:member': members, 'hydra:totalItems': len(members) if total is None else total}


async def collect(answers=None):
    """Collect with canned answers per series: a payload, or an exception to raise."""
    asked = []

    async def request(self, session, params):
        name = TYPE_ID[params['type']]
        asked.append((name, params))
        answer = (answers or {}).get(name, payload())
        if isinstance(answer, Exception):
            raise answer
        size = min(params['itemsPerPage'], 200)  # NED's cap, measured 2026-12-28
        first = (params['page'] - 1) * size
        return {**answer, 'hydra:member': answer['hydra:member'][first:first + size]}

    async def no_sleep(_):
        return None

    collector = NedForecastCollector(api_key='test')
    with patch.object(NedForecastCollector, '_request', request), \
            patch('collectors.base.asyncio.sleep', no_sleep):
        return await collector.collect(START, END), asked, collector


def http_error(status):
    return aiohttp.ClientResponseError(Mock(real_url='https://api.ned.nl/'), (), status=status, message='x')


@pytest.mark.asyncio
async def test_all_series_from_local_midnight_to_the_horizon():
    dataset, asked, _ = await collect()
    assert set(dataset.data) == {'solar', 'wind_onshore', 'wind_offshore', 'load'}
    assert len(asked) == 8  # 223 hours is two pages per series
    for series in dataset.data.values():
        stamps = list(series)
        assert stamps[0] == '2026-12-28T00:00:00+01:00'  # the hour ned_production loses
        assert stamps[-1] == '2027-01-05T07:00:00+01:00'
        assert series[stamps[0]] == {'capacity_kw': 1023.0, 'volume_kwh': 1023.0,
                                     'last_update': '2026-12-28T19:07:11+01:00'}
    assert 'collector_quality_issues' not in dataset.metadata


@pytest.mark.asyncio
@pytest.mark.parametrize('answer, calls', [
    (http_error(503), 3),            # transient: retried
    (http_error(403), 1),            # permanent: not retried
    (payload(total=400), 9),         # NED promises more than it serves: 3 pages, 3 tries
    (payload(hours=0), 1),           # healthy, but nothing there
])
async def test_one_failed_series_is_reported_and_the_rest_published(answer, calls):
    dataset, asked, _ = await collect({'load': answer})
    assert set(dataset.data) == {'solar', 'wind_onshore', 'wind_offshore'}
    assert dataset.metadata['energy_types'] == ['solar', 'wind_onshore', 'wind_offshore']
    assert sum(name == 'load' for name, _ in asked) == calls
    issues = dataset.metadata['collector_quality_issues']
    assert [(i['check_name'], i['details']['scope']) for i in issues] == [
        ('partial_fetch_failed', 'load forecast')]
    assert validate_dataset(dataset, 'ned_forecast_extended').status == 'warning'


@pytest.mark.asyncio
async def test_a_missing_series_is_member_drift_not_a_block():
    full, _, _ = await collect()
    short, _, _ = await collect({'load': http_error(503)})
    drift = classify_data_member_drift(
        compute_shape_signature(full.to_dict()), compute_shape_signature(short.to_dict()))
    assert drift is not None and drift['removed'] == ['load']
    assert 'ned_forecast_extended.json' in MEMBER_MAPPED_FEEDS


@pytest.mark.asyncio
async def test_total_outage_is_an_absent_feed_not_an_empty_one():
    dataset, _, collector = await collect({name: http_error(401) for name in SERIES})
    assert dataset is None
    assert collector.last_error['http_status'] == 401


def test_no_publishable_set_of_series_can_block_the_other_feeds():
    """Every pair of days the collector may publish is member drift, never a drift block."""
    def signature(names):
        row = {'2026-12-28T00:00:00+01:00': {'capacity_kw': 1.0, 'volume_kwh': 1.0, 'last_update': 'x'}}
        return compute_shape_signature({'metadata': {'energy_types': list(names)},
                                        'data': {name: row for name in names}})
    sets = [c for n in range(MIN_SERIES, len(SERIES) + 1) for c in combinations(SERIES, n)]
    assert len(sets) == 5
    for before, after in product(sets, sets):
        if before != after:
            assert classify_data_member_drift(signature(before), signature(after)), (before, after)
    # and the floor is what makes that true
    assert classify_data_member_drift(signature(SERIES), signature(['solar'])) is None


@pytest.mark.asyncio
async def test_two_failed_series_make_the_feed_absent():
    dataset, _, collector = await collect({'load': http_error(503), 'solar': http_error(503)})
    assert dataset is None and collector.last_error is not None


@pytest.mark.asyncio
async def test_one_malformed_record_costs_one_series_and_is_reported():
    bad = payload()
    bad['hydra:member'][50]['lastupdate'] = None
    dataset, _, _ = await collect({'load': bad})
    assert set(dataset.data) == {'solar', 'wind_onshore', 'wind_offshore'}
    assert dataset.metadata['collector_quality_issues'][0]['check_name'] == 'partial_fetch_failed'


@pytest.mark.asyncio
@pytest.mark.parametrize('hours, published', [(60, True), (3, False)])  # 3: all before local midnight
async def test_a_short_series_is_reported(hours, published):
    dataset, _, _ = await collect({'load': payload(hours=hours)})
    assert ('load' in dataset.data) is published
    assert [i['check_name'] for i in dataset.metadata['collector_quality_issues']] == ['short_horizon']


def test_october_clock_change_keeps_both_two_o_clocks():
    first = datetime(2027, 10, 30, 22, tzinfo=timezone.utc)  # local midnight 10-31, a 25-hour day
    records = [{'validfrom': (first + timedelta(hours=h)).isoformat(), 'capacity': h, 'volume': h,
                'lastupdate': '2027-10-30T18:00:00+00:00'} for h in range(25)]
    day = datetime(2027, 10, 31, tzinfo=AMS)
    rows = NedForecastCollector._parse_series(records, day, day + timedelta(days=1))
    assert [r['volume_kwh'] for r in rows.values()] == [float(h) for h in range(25)]
    assert list(rows)[2:4] == ['2027-10-31T02:00:00+02:00', '2027-10-31T02:00:00+01:00']


@pytest.mark.asyncio
async def test_a_series_stuck_at_zero_is_reported():
    zeros = payload()
    for record in zeros['hydra:member']:
        record['volume'] = 0
    dataset, _, _ = await collect({'load': zeros})
    report = validate_dataset(dataset, 'ned_forecast_extended')
    assert [i.check_name for i in report.issues] == ['flatline:load/volume_kwh']
