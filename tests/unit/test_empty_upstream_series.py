"""Series and borders that upstream answers with nothing must be reported (#49, #54)."""
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo

import pandas as pd
import pytest

from collectors.entsoe_flows import EntsoeFlowsCollector
from collectors.ned import NedCollector

AMS = ZoneInfo('Europe/Amsterdam')
START = datetime(2026, 12, 26, tzinfo=AMS)
END = START + timedelta(days=1)
TS = {(START + timedelta(hours=h)).isoformat(): {'capacity_kw': 1.0} for h in range(24)}


def _ned(data, failed=()):
    collector = NedCollector(api_key='x')
    for scope in failed:
        collector._record_swallowed_error(scope, RuntimeError('boom'))
    collector._validate_data(data, START, END)
    return [(i['check_name'], i['details'].get('missing') or i['details'].get('scope'))
            for i in collector._collector_quality_issues]


def _full():
    return {t: {'forecast': dict(TS), 'actual': dict(TS)}
            for t in ('solar', 'wind_onshore', 'wind_offshore')}


def test_ned_complete_feed_files_nothing():
    assert _ned(_full()) == []


@pytest.mark.parametrize('empty', ['absent', 'empty'])
def test_ned_missing_half_is_filed(empty):
    data = _full()
    if empty == 'absent':
        del data['wind_offshore']['actual']
    else:
        data['wind_offshore']['actual'] = {}
    assert _ned(data) == [('series_completeness', ['wind_offshore actual'])]


def test_ned_failed_request_is_not_filed_twice():
    data = _full()
    data['solar'] = {'actual': dict(TS)}
    assert _ned(data, failed=['solar forecast']) == [('partial_fetch_failed', 'solar forecast')]


def _flows(raw):
    collector = EntsoeFlowsCollector(api_key='x')
    parsed = collector._parse_response(raw, START, END)
    collector._validate_data(parsed, START, END)
    return collector, parsed, collector._get_metadata(START, END)


def _series(value=100.0):
    return pd.Series(value, index=pd.date_range(START, periods=24, freq='h'))


def _all_borders():
    return {b[2]: _series() for b in EntsoeFlowsCollector.NL_BORDERS}


def test_flows_complete_feed_files_nothing():
    collector, parsed, metadata = _flows(_all_borders())
    assert collector._collector_quality_issues == []
    assert len(metadata['borders']) == 10 == len(parsed['summary']['borders'])


@pytest.mark.parametrize('how', ['no answer', 'only empty values'])
def test_flows_missing_border_is_filed_and_not_claimed(how):
    raw = _all_borders()
    if how == 'no answer':
        del raw['NL→GB']
    else:
        raw['NL→GB'] = _series(float('nan'))
    collector, parsed, metadata = _flows(raw)
    (issue,) = collector._collector_quality_issues
    assert issue['check_name'] == 'border_completeness'
    assert issue['details']['missing'] == ['NL→GB']
    assert 'NL→GB' not in metadata['borders'] and len(metadata['borders']) == 9
    assert metadata['borders'] == issue['details']['delivered']
    assert 'NL→GB' not in parsed['summary']['borders']


def test_flows_reused_collector_does_not_claim_the_last_runs_borders():
    collector, _, _ = _flows(_all_borders())
    collector._validate_data(collector._parse_response({}, START, END), START, END)
    assert collector._get_metadata(START, END)['borders'] == []
