"""Persistent-issue escalation and upstream error detail (2026-12-12).

TenneT's balance_delta was synthesised as zeros on 165 daily runs: the same
WARNING every day, never escalated, and its reason dropped the upstream
response that named the cause (HTTP 422 "Period out of bounds", measured once). These tests pin the two fixes, for every feed:
  1. utils.data_quality issue streaks: recurring issues are counted per slot
     and listed once they persist (never blocking);
  2. collectors._http_classifier.describe_http_error: status + scrubbed body,
     carried by BaseCollector.last_error, _record_swallowed_error and TenneT.
"""
from datetime import datetime, timedelta
from unittest.mock import MagicMock, Mock
from zoneinfo import ZoneInfo

import pytest
import requests

from collectors._http_classifier import describe_http_error, raise_if_permanent, scrub_excerpt
from collectors.base import NonRetryableError
from collectors.tennet import TennetCollector
from utils.data_quality import (
    PERSISTENT_ISSUE_RUNS,
    issue_keys,
    persistent_issues,
    update_issue_streaks,
)

SECRET = 'abcdef0123456789abcdef0123456789abcdef'


def _http_error(status: int, body: str, url: str = 'https://h/api?securityToken=' + SECRET):
    resp = requests.Response()
    resp.status_code = status
    resp._content = body.encode()
    resp.url = url
    return requests.HTTPError(f"{status} Client Error for url: {url}", response=resp)


def _report(*issues, missing=()):
    """Minimal to_dict()-shaped report: issues as (dataset, check, severity)."""
    by_ds = {}
    for ds, check, sev in issues:
        by_ds.setdefault(ds, []).append({'check_name': check, 'severity': sev})
    return {
        'dataset_reports': [{'dataset_name': d, 'issues': i} for d, i in by_ds.items()],
        'datasets_missing': list(missing),
    }


# --- 1. issue streaks -------------------------------------------------------

@pytest.mark.unit
class TestIssueKeys:
    def test_warning_or_worse_counts_info_does_not(self):
        keys = issue_keys(_report(('a', 'x', 'warning'), ('a', 'y', 'error'),
                                  ('b', 'z', 'critical'), ('b', 'q', 'info')))
        assert keys == {'a:x', 'a:y', 'b:z'}

    def test_missing_feed_counts_by_registered_severity(self):
        # grid_imbalance is registered 'warning'; an unknown name defaults to info.
        keys = issue_keys(_report(missing=['grid_imbalance', 'not_a_feed']))
        assert keys == {'grid_imbalance:missing'}

    def test_empty_report(self):
        assert issue_keys({}) == set()


@pytest.mark.unit
class TestUpdateIssueStreaks:
    def test_new_key_starts_at_one(self):
        s = update_issue_streaks({}, {'a:x'}, '2026-12-01')
        assert s == {'a:x': {'runs': 1, 'first_seen': '2026-12-01', 'last_seen': '2026-12-01'}}

    def test_next_slot_increments_and_keeps_first_seen(self):
        s = update_issue_streaks({}, {'a:x'}, '2026-12-01')
        s = update_issue_streaks(s, {'a:x'}, '2026-12-02')
        assert s['a:x']['runs'] == 2 and s['a:x']['first_seen'] == '2026-12-01'

    def test_same_slot_rerun_does_not_count_again(self):
        # sadalsuud retries a short slot hourly; that must not inflate the streak.
        s = update_issue_streaks({}, {'a:x'}, '2026-12-01')
        for _ in range(5):
            s = update_issue_streaks(s, {'a:x'}, '2026-12-01')
        assert s['a:x']['runs'] == 1

    def test_absent_key_ends_its_streak(self):
        s = update_issue_streaks({}, {'a:x', 'b:y'}, '2026-12-01')
        s = update_issue_streaks(s, {'b:y'}, '2026-12-02')
        assert 'a:x' not in s
        s = update_issue_streaks(s, {'a:x', 'b:y'}, '2026-12-03')
        assert s['a:x']['runs'] == 1

    @pytest.mark.parametrize('prior', [None, [], 'junk', {'a:x': 'junk'}, {'a:x': {'runs': 'two'}}])
    def test_malformed_prior_restarts_instead_of_raising(self, prior):
        s = update_issue_streaks(prior, {'a:x'}, '2026-12-01')
        assert s['a:x']['runs'] == 1


@pytest.mark.unit
class TestPersistentIssues:
    def test_threshold_and_order(self):
        s = {'a:x': {'runs': PERSISTENT_ISSUE_RUNS - 1, 'first_seen': 'd'},
             'b:y': {'runs': PERSISTENT_ISSUE_RUNS, 'first_seen': 'd'},
             'c:z': {'runs': 165, 'first_seen': '2026-06-08'}}
        assert [h['key'] for h in persistent_issues(s)] == ['c:z', 'b:y']

    def test_balance_delta_would_have_escalated_on_day_three(self):
        """The incident, replayed: the same warning on consecutive slots."""
        report = _report(('grid_imbalance', 'balance_delta_synthesised', 'warning'))
        s = {}
        start = datetime(2026, 6, 8)
        flagged_on = None
        for day in range(10):
            date = (start + timedelta(days=day)).strftime('%Y-%m-%d')
            s = update_issue_streaks(s, issue_keys(report), date)
            if persistent_issues(s) and flagged_on is None:
                flagged_on = day + 1
        assert flagged_on == PERSISTENT_ISSUE_RUNS


# --- 2. error detail --------------------------------------------------------

@pytest.mark.unit
class TestDescribeHttpError:
    def test_status_and_body(self):
        d = describe_http_error(_http_error(422, '{"error":"Period out of bounds, check documentation"}'))
        assert d['http_status'] == 422
        assert 'Period out of bounds' in d['response_excerpt']

    def test_never_carries_the_url_or_a_secret(self):
        d = describe_http_error(_http_error(401, f'bad apikey={SECRET} at https://h/p?token={SECRET}'))
        assert SECRET not in str(d)
        assert 'securityToken' not in str(d)

    def test_follows_a_wrapping_nonretryable_error(self):
        try:
            raise_if_permanent(_http_error(422, '{"error":"Period out of bounds"}'), context='T')
        except NonRetryableError as wrapped:
            d = describe_http_error(wrapped)
        assert d['http_status'] == 422 and 'Period out of bounds' in d['response_excerpt']

    def test_mock_response_without_text_is_safe(self):
        exc = Exception('x')
        exc.response = MagicMock(status_code=500)  # .text is a MagicMock, not a str
        d = describe_http_error(exc)
        assert d['http_status'] == 500 and 'response_excerpt' not in d

    def test_plain_exception(self):
        assert describe_http_error(TimeoutError()) == {'error_type': 'TimeoutError', 'http_status': None}

    def test_excerpt_is_bounded(self):
        assert len(scrub_excerpt('x ' * 1000)) <= 301


@pytest.mark.unit
@pytest.mark.asyncio
class TestCollectorsCarryTheDetail:
    async def test_base_collect_sets_last_error_on_failure_and_clears_it(self):
        c = TennetCollector(api_key='k')
        c.client.query_settlement_prices = Mock(side_effect=_http_error(401, '{"error":"invalid key"}'))
        start = datetime(2026, 12, 10, tzinfo=ZoneInfo('Europe/Amsterdam'))
        assert await c.collect(start, start + timedelta(days=1)) is None
        assert c.last_error['http_status'] == 401
        assert 'invalid key' in c.last_error['response_excerpt']

    async def test_tennet_synthesised_issue_carries_the_422_body(self):
        from tests.unit.test_tennet_collector import create_sample_settlement_prices_df
        c = TennetCollector(api_key='k')
        c.client.query_settlement_prices = Mock(return_value=create_sample_settlement_prices_df())
        c.client.query_balance_delta = Mock(
            side_effect=_http_error(422, '{"error":"Period out of bounds, check documentation"}'))
        start = datetime(2026, 12, 10, tzinfo=ZoneInfo('Europe/Amsterdam'))
        await c._fetch_raw_data(start, start + timedelta(days=1))
        (issue,) = [i for i in c._collector_quality_issues if i['check_name'] == 'balance_delta_synthesised']
        assert issue['details']['http_status'] == 422
        assert 'Period out of bounds' in issue['details']['response_excerpt']
        assert issue['details']['reason'] == 'endpoint permanent error'

    async def test_record_swallowed_error_files_a_partial_fetch_issue(self):
        c = TennetCollector(api_key='k')
        c._reset_quality_issues()
        c._record_swallowed_error('wind_offshore forecast', _http_error(503, 'Service Unavailable'))
        (issue,) = c._collector_quality_issues
        assert issue['check_name'] == 'partial_fetch_failed'
        assert issue['severity'] == 'warning'
        assert issue['details']['scope'] == 'wind_offshore forecast'
        assert issue['details']['http_status'] == 503
        assert SECRET not in str(issue)


# --- 3. end to end: run_collection.sh mails a persistent issue once ----------

def test_run_collection_mails_persistent_issues_once(tmp_path):
    """The report's persistent_issues reach the commit subject and the mail;
    an unchanged list on the next slot does not mail again."""
    from tests.unit.test_run_collection_slot import FETCHER, Box
    box = Box(tmp_path)
    fetcher = FETCHER.replace(
        '"n": os.urandom(4).hex()}))',
        '"n": os.urandom(4).hex(), "persistent_issues": [{"key": '
        '"grid_imbalance:balance_delta_synthesised", "runs": 165, "first_seen": "2026-06-08"}]}))')
    assert fetcher != FETCHER
    box.push_other('data_fetcher.py', fetcher)
    mails = tmp_path / 'mails'
    notify = tmp_path / 'notify.py'
    notify.write_text('import sys\nopen(%r, "a").write(sys.stdin.read() + "\\n---\\n")\nprint("SENT: ok")\n' % str(mails))

    p = box.run(EDH_NOTIFY=str(notify))
    assert p.returncode == 0, p.stdout + p.stderr
    assert any('[NOTE: persistent: grid_imbalance:balance_delta_synthesised]' in s for s in box.subjects())
    body = mails.read_text()
    assert 'grid_imbalance:balance_delta_synthesised: 165 slots in a row, since 2026-06-08' in body

    p = box.run(EDH_NOTIFY=str(notify), now='2026-12-12T19:30')
    assert p.returncode == 0, p.stdout + p.stderr
    assert mails.read_text().count('---') == 1  # same notes: no second mail


# --- 4. review fixes ---------------------------------------------------------

@pytest.mark.unit
@pytest.mark.asyncio
async def test_issues_from_a_failed_attempt_do_not_survive_the_retry():
    """EnergyZero-style: attempt 1 records partial failures then raises;
    attempt 2 succeeds. The published issues must be attempt 2's only."""
    c = TennetCollector(api_key='k')
    c.retry_config.initial_delay = 0
    c._reset_quality_issues()
    c._add_quality_issue('before_retry', 'warning', 'kept')
    calls = {'n': 0}

    async def flaky():
        calls['n'] += 1
        if calls['n'] == 1:
            c._record_swallowed_error('day 1', TimeoutError())
            raise ConnectionError('transient')
        return 'ok'

    assert await c._retry_with_backoff(flaky) == 'ok'
    assert [i['check_name'] for i in c._collector_quality_issues] == ['before_retry']


@pytest.mark.unit
def test_note_failure_never_raises_even_if_the_response_does():
    class Exploding:
        status_code = 500
        @property
        def text(self):
            raise RuntimeError('content already consumed')
    exc = Exception('x')
    exc.response = Exploding()
    c = TennetCollector(api_key='k')
    c._note_failure(exc)
    assert c.last_error['http_status'] == 500
    c._record_swallowed_error('scope', exc)  # must not raise either


@pytest.mark.unit
def test_report_redaction_by_value_catches_a_short_key():
    import configparser
    from data_fetcher import redact_known_secrets
    cfg = configparser.ConfigParser()
    cfg['api_keys'] = {'alpha_vantage': 'ABCD1234EFGH5678'}
    text = "{'response_excerpt': \"API key 'ABCD1234EFGH5678' is invalid\"}"
    assert 'ABCD1234EFGH5678' not in redact_known_secrets(text, cfg)


@pytest.mark.unit
def test_bearer_token_is_scrubbed():
    assert 'tok123' not in scrub_excerpt('Authorization: Bearer tok123')


# --- 5. TenneT balance delta in 4-hour windows -------------------------------

@pytest.mark.unit
def test_twelve_second_rows_average_into_quarter_hours():
    import pandas as pd
    idx = pd.date_range('2026-12-10 00:00', periods=150, freq='12s', tz='Europe/Amsterdam')
    df = pd.DataFrame({'Power In Igcc': [10.0] * 75 + [30.0] * 75}, index=idx)
    out = TennetCollector._to_quarter_hours(df)
    assert list(out.index.strftime('%H:%M')) == ['00:00', '00:15']
    assert list(out['Power In Igcc']) == [10.0, 30.0]


@pytest.mark.unit
@pytest.mark.asyncio
async def test_a_day_takes_six_windows_of_at_most_four_hours():
    from tests.unit.test_tennet_collector import (
        create_sample_balance_delta_df, create_sample_settlement_prices_df)
    c = TennetCollector(api_key='k')
    c.client.query_settlement_prices = Mock(return_value=create_sample_settlement_prices_df())
    c.client.query_balance_delta = Mock(return_value=create_sample_balance_delta_df())
    start = datetime(2026, 12, 10, tzinfo=ZoneInfo('Europe/Amsterdam'))
    await c._fetch_raw_data(start, start + timedelta(days=1))
    spans = [(call.args[1] - call.args[0]) for call in c.client.query_balance_delta.call_args_list]
    assert len(spans) == 6 and max(spans) <= timedelta(hours=4)
    assert c._last_balance_delta_status == 'complete'


@pytest.mark.unit
def test_balance_without_a_settlement_price_invents_no_price():
    import pandas as pd
    from tests.unit.test_tennet_collector import (
        create_sample_balance_delta_df, create_sample_settlement_prices_df)
    settlement = create_sample_settlement_prices_df().iloc[:2]  # 00:00, 00:15 only
    c = TennetCollector(api_key='k')
    start = datetime(2025, 11, 15, tzinfo=ZoneInfo('Europe/Amsterdam'))
    parsed = c._parse_response({'settlement_prices': settlement,
                                'balance_delta': create_sample_balance_delta_df()},
                               start, start + timedelta(days=1))
    assert len(parsed) == 2  # the old code added 00:30, 00:45 with imbalance_price 0.0


@pytest.mark.unit
@pytest.mark.asyncio
@pytest.mark.parametrize('day', ['2026-10-25', '2026-03-29', '2026-12-10'])
async def test_dst_days_use_windows_of_at_most_four_real_hours(day):
    """The October day is 25h: wall-clock windows made its first one 5h."""
    from tests.unit.test_tennet_collector import create_sample_settlement_prices_df
    import pandas as pd
    tz = ZoneInfo('Europe/Amsterdam')
    start = datetime.fromisoformat(day).replace(tzinfo=tz)
    end = start + timedelta(days=1)  # wall-clock next midnight
    def rows(d_from, d_to):  # 12-s rows across the window, correctly indexed
        idx = pd.date_range(d_from, d_to, freq='12s', inclusive='left')
        return pd.DataFrame({'Power In Igcc': 5.0, 'Power Out Igcc': 1.0}, index=idx)
    c = TennetCollector(api_key='k')
    c.client.query_settlement_prices = Mock(return_value=create_sample_settlement_prices_df())
    c.client.query_balance_delta = Mock(side_effect=rows)
    df, ok, total = await c._fetch_balance_delta_chunked(start, end)
    spans = [(a.args[1] - a.args[0]) for a in c.client.query_balance_delta.call_args_list]
    assert max(spans) <= timedelta(hours=4) and ok == total
    from datetime import timezone
    # Same-zone datetime subtraction is wall-clock in Python: measure in UTC.
    real_hours = (end.astimezone(timezone.utc) - start.astimezone(timezone.utc)).total_seconds() / 3600
    assert len(df) == int(real_hours * 4)  # every real quarter hour, once


@pytest.mark.unit
def test_misindexed_windows_are_caught_by_coverage():
    """If every window's rows land on 00:00-04:00 (a per-request Isp), the
    dedup keeps window 1 and 80 of 96 quarters stay 0.0: must not be 'complete'."""
    import pandas as pd
    tz = ZoneInfo('Europe/Amsterdam')
    start = datetime(2026, 12, 10, tzinfo=tz)
    q = pd.date_range(start, periods=96, freq='15min')
    settlement = pd.DataFrame({'Mid Price': 50.0}, index=q)
    balance = pd.DataFrame({'Power In Igcc': 5.0, 'Power Out Igcc': 1.0}, index=q[:16])
    c = TennetCollector(api_key='k')
    c._reset_quality_issues()
    c._last_balance_delta_status = 'complete'
    c._parse_response({'settlement_prices': settlement, 'balance_delta': balance},
                      start, start + timedelta(days=1))
    assert c._last_balance_delta_status == 'partial'
    (issue,) = [i for i in c._collector_quality_issues if i['check_name'] == 'balance_delta_coverage']
    assert issue['details'] == {'matched': 16, 'total': 96}
