"""Elspot fetches every delivery day of the requested window, not the wall clock's day (#34)."""
from datetime import datetime, timedelta
from types import SimpleNamespace
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
from pynordpool.exceptions import NordPoolEmptyResponseError, NordPoolError

from collectors.base import RetryConfig
from collectors.elspot import ElspotCollector

AMS = ZoneInfo('Europe/Amsterdam')


class FakeClient:
    """Serves quarter-hour prices for a delivery day; `errors` maps a date to an exception,
    `priceless` lists dates answered without an NL price."""

    def __init__(self, errors=None, priceless=()):
        self.errors = errors or {}
        self.priceless = priceless
        self.requested = []

    async def async_get_delivery_period(self, target_date, currency, areas):
        day = target_date.strftime('%Y-%m-%d')
        self.requested.append(day)
        if day in self.errors:
            raise self.errors[day]
        if day in self.priceless:
            return SimpleNamespace(entries=[])
        start = target_date.replace(tzinfo=AMS).astimezone(ZoneInfo('UTC'))
        end = (target_date + timedelta(days=1)).replace(tzinfo=AMS).astimezone(ZoneInfo('UTC'))
        quarters = int((end - start) / timedelta(minutes=15))
        return SimpleNamespace(entries=[
            SimpleNamespace(start=start + timedelta(minutes=15 * i), entry={'NL': float(i)})
            for i in range(quarters)
        ])


async def collect(client, day, attempts=1):
    """Collect the window data_fetcher asks for: `day` through the end of the next day."""
    start = datetime.strptime(day, '%Y-%m-%d').replace(tzinfo=AMS)
    end = start + timedelta(days=2) - timedelta(seconds=1)
    collector = ElspotCollector(retry_config=RetryConfig(max_attempts=attempts, initial_delay=0))
    with patch('collectors.elspot.NordPoolClient', return_value=client):
        return await collector.collect(start, end, country_code='NL')


@pytest.mark.asyncio
@pytest.mark.parametrize('day, next_day, points', [
    ('2025-01-15', '2025-01-16', 48),
    ('2025-03-29', '2025-03-30', 47),  # clocks go forward on D+1
    ('2025-10-25', '2025-10-26', 49),  # clocks go back on D+1
])
async def test_fetches_both_days_of_a_window_in_the_past(day, next_day, points):
    client = FakeClient()
    result = await collect(client, day)
    assert client.requested == [day, next_day]
    assert len(result.data) == points
    assert {ts[:10] for ts in result.data} == {day, next_day}
    assert not result.metadata.get('collector_quality_issues')


@pytest.mark.asyncio
@pytest.mark.parametrize('lost, kept', [('2025-01-15', '2025-01-16'), ('2025-01-16', '2025-01-15')])
async def test_one_missing_day_keeps_the_other_and_is_reported(lost, kept):
    result = await collect(FakeClient({lost: NordPoolEmptyResponseError('Empty response')}), '2025-01-15')
    assert {ts[:10] for ts in result.data} == {kept}
    (issue,) = result.metadata['collector_quality_issues']
    assert issue['check_name'] == 'partial_fetch_failed'
    assert lost in issue['details']['scope']


@pytest.mark.asyncio
@pytest.mark.parametrize('flaky', ['2025-01-15', '2025-01-16'])
async def test_a_transient_failure_of_one_day_is_retried(flaky):
    class FlakyClient(FakeClient):
        async def async_get_delivery_period(self, target_date, currency, areas):
            try:
                return await super().async_get_delivery_period(target_date, currency, areas)
            finally:
                self.errors.pop(target_date.strftime('%Y-%m-%d'), None)

    client = FlakyClient({flaky: TimeoutError()})
    result = await collect(client, '2025-01-15', attempts=3)
    assert len(result.data) == 48
    assert list(result.data) == sorted(result.data)
    assert client.requested == ['2025-01-15', '2025-01-16', flaky]  # only the lost day again
    assert not result.metadata.get('collector_quality_issues')


@pytest.mark.asyncio
async def test_a_day_answered_without_prices_is_reported():
    result = await collect(FakeClient(priceless=['2025-01-16']), '2025-01-15')
    assert {ts[:10] for ts in result.data} == {'2025-01-15'}
    (issue,) = result.metadata['collector_quality_issues']
    assert issue['check_name'] == 'partial_fetch_failed'
    assert '2025-01-16' in issue['details']['scope']


@pytest.mark.asyncio
async def test_a_utc_window_asks_for_amsterdam_delivery_days():
    client = FakeClient()
    utc = ZoneInfo('UTC')
    collector = ElspotCollector(retry_config=RetryConfig(max_attempts=1))
    with patch('collectors.elspot.NordPoolClient', return_value=client):
        await collector.collect(datetime(2025, 1, 15, tzinfo=utc), datetime(2025, 1, 16, tzinfo=utc))
    assert client.requested == ['2025-01-15', '2025-01-16']


@pytest.mark.asyncio
async def test_both_days_missing_is_a_failed_collection():
    error = NordPoolError('down')
    assert await collect(FakeClient({'2025-01-15': error, '2025-01-16': error}), '2025-01-15') is None
