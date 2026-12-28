"""#110: gas_flows is the Dutch grid only. #111: one price series holds one instrument, no stale quote."""
from datetime import datetime, timedelta
from unittest.mock import AsyncMock, MagicMock, patch
from zoneinfo import ZoneInfo

import pytest

from collectors.base import NonRetryableError
from collectors.entsog_flows import EntsogFlowsCollector
from collectors.market_proxies import MarketProxyCollector

TZ = ZoneInfo('Europe/Amsterdam')
START, END = datetime(2026, 12, 27, tzinfo=TZ), datetime(2026, 12, 28, tzinfo=TZ)


def _row(day, direction, gwh, label='Bocholtz', operator='NL-TSO-0001'):
    return {'periodFrom': f'2026-12-{day}T06:00:00+01:00', 'directionKey': direction, 'pointLabel': label,
            'value': None if gwh is None else gwh * 1e6, 'operatorKey': operator}


def _parse(*rows):
    return EntsogFlowsCollector()._parse_response({'records': list(rows)}, START, END)


def test_virtual_points_and_running_day_left_out_and_no_fake_zero():
    data = _parse(_row(26, 'entry', 1700), _row(26, 'exit', 1690), _row(26, 'exit', 441, 'VIP TTF-THE-H'),
                  _row(27, 'entry', None), _row(28, 'entry', 300))
    assert list(data) == ['2026-12-26T00:00:00+01:00']
    assert data['2026-12-26T00:00:00+01:00']['exit_total_gwh'] == 1690


@pytest.mark.parametrize('entry,exit_,fires', [(1700, 1690, False), (1426, 1709, False),
                                               (1700, 1000, True), (20940, 17170, True)])
def test_implausible_totals_are_reported(entry, exit_, fires):
    c = EntsogFlowsCollector()
    data = c._parse_response({'records': [_row(26, 'entry', entry), _row(26, 'exit', exit_)]}, START, END)
    with patch.object(c, '_add_quality_issue') as issue:
        c._validate_data(data, START, END)
    assert issue.called is fires


def _session(rows, seen):
    response = MagicMock(status=200, json=AsyncMock(return_value={'operationaldata': rows}))
    def get(url, params):
        seen.update(params)
        return MagicMock(__aenter__=AsyncMock(return_value=response), __aexit__=AsyncMock(return_value=False))
    session = MagicMock(get=get)
    return MagicMock(__aenter__=AsyncMock(return_value=session), __aexit__=AsyncMock(return_value=False))


@pytest.mark.asyncio
async def test_asks_for_the_dutch_operator_and_refuses_an_ignored_filter():
    seen = {}
    with patch('collectors.entsog_flows.aiohttp.ClientSession', return_value=_session([_row(26, 'entry', 1)], seen)):
        await EntsogFlowsCollector()._fetch_raw_data(START, END)
    assert seen['operatorKey'] == 'NL-TSO-0001' and seen['from'] == '2026-12-26'
    europe = [_row(26, 'entry', 1), _row(26, 'entry', 1, operator='DE-TSO-0001')]
    with patch('collectors.entsog_flows.aiohttp.ClientSession', return_value=_session(europe, {})):
        with pytest.raises(ValueError, match='ignored'):
            await EntsogFlowsCollector()._fetch_raw_data(START, END)
    with pytest.raises(NonRetryableError):
        await EntsogFlowsCollector(country_code='DE')._fetch_raw_data(START, END)


def _quote(symbol, age):
    day = (datetime.now(TZ) - timedelta(days=age)).strftime('%Y-%m-%d')
    return {'ticker': symbol, 'price': 80.0, 'date': day, 'source': 'test', 'history': {day: 80.0}}


@pytest.mark.asyncio
async def test_stale_quote_is_no_quote_and_no_other_fund_steps_in():
    c = MarketProxyCollector(api_key='x')
    asked = []
    async def alpha(session, symbol):
        asked.append(symbol)
        return _quote(symbol, 280)
    def yahoo(symbol, period='30d'):
        asked.append(symbol)
        return _quote(symbol, 280)
    with patch.object(c, '_fetch_alpha_vantage_quote', alpha), patch.object(c, '_fetch_yfinance_sync', yahoo), \
            patch('collectors.market_proxies.YFINANCE_AVAILABLE', True), \
            patch.object(c, '_add_quality_issue') as issue:
        assert await c._fetch_commodity(None, 'carbon', c.CARBON_CONFIG) is None
        assert await c._fetch_commodity(None, 'gas', c.GAS_CONFIG) is None
    assert asked == ['CO2.L', 'UNG', 'UNG']
    assert {call.args[0] for call in issue.call_args_list} == {'stale_price'}


@pytest.mark.asyncio
async def test_fresh_carbon_is_in_euro():
    c = MarketProxyCollector(api_key='x')
    with patch.object(c, '_fetch_yfinance_sync', lambda s, p='30d': _quote(s, 3)), \
            patch('collectors.market_proxies.YFINANCE_AVAILABLE', True):
        quote = await c._fetch_commodity(None, 'carbon', c.CARBON_CONFIG)
    assert (quote['ticker'], quote['currency']) == ('CO2.L', 'EUR')


@pytest.mark.parametrize('name,end,last', [
    ('261227_183312', '2026-12-28', '2026-12-26'),   # evening: the gas day of the run is still running
    ('261219_033431', '2026-12-18', '2026-12-17'),   # night retry of the 12-18 slot
    ('260828_004401', '2026-08-28', '2026-08-26'),   # after midnight: gas day 08-27 still running
    ('261105_235959', '2026-11-05', '2026-11-04'),   # backfill
])
def test_repair_uses_only_days_finished_at_collection(name, end, last):
    from scripts.repair_gas_flows import finished_days
    days = finished_days(name, datetime.fromisoformat(end).replace(tzinfo=TZ).isoformat())
    assert len(days) == 2 and days[1].startswith(last)
