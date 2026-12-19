"""A held slot is collected again every hour: a complete TenneT day must be fetched once."""
import json
from datetime import datetime, timedelta
from unittest.mock import Mock
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from collectors.tennet import TennetCollector

AMS = ZoneInfo('Europe/Amsterdam')
DAY = datetime(2026, 12, 18, tzinfo=AMS)


def collector(day=DAY, balance_error=None, drop=0):
    """A collector whose client serves a full day (minus `drop` price rows)."""
    end = day + timedelta(days=1)
    idx = pd.date_range(pd.Timestamp(day), pd.Timestamp(end), freq='15min', inclusive='left')
    c = TennetCollector(api_key='k')
    c.client.query_settlement_prices = Mock(
        return_value=pd.DataFrame({'Mid Price': 50.0}, index=idx[:len(idx) - drop]))

    def balance(w_start, w_end):
        if balance_error:
            raise balance_error
        rows = idx[(idx >= w_start) & (idx < w_end)]
        return pd.DataFrame({'Power In Igcc': 30.0, 'Power Out Igcc': 10.0}, index=rows)
    c.client.query_balance_delta = Mock(side_effect=balance)
    return c


async def run(c, day=DAY):
    return await c.collect(day, day + timedelta(days=1))


def calls(c):
    return c.client.query_settlement_prices.call_count + c.client.query_balance_delta.call_count


@pytest.fixture
def cache(tmp_path, monkeypatch):
    path = tmp_path / 'tennet_day.json'
    monkeypatch.setenv('EDH_TENNET_CACHE', str(path))
    return path


@pytest.mark.asyncio
async def test_second_run_publishes_the_same_day_without_a_call(cache):
    first = await run(collector())
    again = collector(balance_error=RuntimeError('quota spent'))
    second = await run(again)
    assert calls(again) == 0
    assert second.to_dict() == first.to_dict()
    assert second.metadata['balance_delta_status'] == 'complete'
    assert 'collector_quality_issues' not in second.metadata


@pytest.mark.asyncio
@pytest.mark.parametrize('day,points', [
    (datetime(2026, 10, 25, tzinfo=AMS), 100), (datetime(2026, 3, 29, tzinfo=AMS), 92)])
async def test_clock_change_days_are_kept_whole(cache, day, points):
    assert (await run(collector(day), day)).metadata['data_points'] == points
    again = collector(day)
    assert (await run(again, day)).metadata['data_points'] == points
    assert calls(again) == 0


@pytest.mark.asyncio
async def test_another_day_is_fetched(cache):
    await run(collector())
    nxt = DAY + timedelta(days=1)
    c = collector(nxt)
    data = await run(c, nxt)
    assert calls(c) == 7
    assert all(ts.startswith('2026-12-19') for ts in data.data['balance_delta'])


@pytest.mark.asyncio
@pytest.mark.parametrize('broken', [{'balance_error': RuntimeError('x')}, {'drop': 1}])
async def test_an_incomplete_day_is_not_kept(cache, broken):
    assert await run(collector(**broken)) is not None
    assert not cache.exists()


@pytest.mark.asyncio
async def test_a_nearly_complete_day_says_why_it_is_not_kept(cache, caplog):
    c = collector()
    full = c.client.query_balance_delta.side_effect
    c.client.query_balance_delta.side_effect = lambda a, b: full(a, b).iloc[1:] if a == DAY else full(a, b)
    assert (await run(c)).metadata['balance_delta_status'] == 'complete'
    assert not cache.exists() and 'not kept' in caplog.text


@pytest.mark.asyncio
@pytest.mark.parametrize('damage', ['text', 'list', 'gap', 'unknown', 'nan', 'bool'])
async def test_a_damaged_file_is_fetched_again(cache, damage):
    await run(collector())
    saved = json.loads(cache.read_text())
    first = next(iter(saved['data']))
    if damage == 'gap':
        del saved['data'][first]
    if damage == 'unknown':
        saved['data'][first]['direction'] = 'unknown'
    if damage in ('nan', 'bool'):
        saved['data'][first]['balance_delta'] = {'nan': float('nan'), 'bool': True}[damage]
    cache.write_text({'text': '{"window', 'list': '[]'}.get(damage) or json.dumps(saved))
    c = collector()
    assert (await run(c)).metadata['data_points'] == 96
    assert calls(c) == 7


@pytest.mark.asyncio
async def test_an_unwritable_path_does_not_cost_the_data(monkeypatch, tmp_path):
    monkeypatch.setenv('EDH_TENNET_CACHE', str(tmp_path / 'missing' / 'x.json'))
    assert (await run(collector())).metadata['data_points'] == 96


@pytest.mark.asyncio
async def test_off_without_the_variable(monkeypatch):
    monkeypatch.delenv('EDH_TENNET_CACHE', raising=False)
    await run(collector())
    c = collector()
    await run(c)
    assert calls(c) == 7
