"""Border capacity (#112). C1-C10 are the FMEA rows in memory/work-items/entsoe-capacity-outages.md."""
import ast
import json
import threading
import time
from datetime import datetime, timedelta, timezone
from itertools import product
from pathlib import Path
from unittest.mock import patch
from zoneinfo import ZoneInfo

import pytest
import requests
from entsoe.exceptions import NoMatchingDataError
from entsoe.mappings import lookup_area

import collectors.entsoe_capacity as ec
from collectors._entsoe_shared import ENTSOE_API_HOST
from collectors._host_breaker import get_host_breaker
from collectors.entsoe_capacity import (
    DAY_AHEAD, DIRECTIONS, WEEK_AHEAD, EntsoeCapacityCollector, parse_capacity)
from scripts.detect_schema_drift import _partition_member_drift
from utils.data_quality import validate_dataset
from utils.shape_signature import compute_shape_signature
from utils.span_signature import SPAN_TOLERANCE_DAYS

ROOT = Path(__file__).resolve().parents[2]
SAVED = ROOT / 'tests' / 'fixtures' / 'a61'   # real answers of 2027-01-01
AMS = ZoneInfo('Europe/Amsterdam')
SLOT = datetime(2027, 1, 1, tzinfo=AMS)       # a Friday
EVENING = datetime(2027, 1, 1, 19, 35, tzinfo=AMS)
KEYS = list(product(DIRECTIONS, (DAY_AHEAD, WEEK_AHEAD)))


def saved(name):
    return (SAVED / f'{name}.xml').read_text()


def xml(direction, section, values=None, start=SLOT, end=None, curve='A03', unit='MAW', resolution=None):
    """An answer in ENTSO-E's form. `values` = {position: MW}."""
    out_zone, in_zone = DIRECTIONS[direction]
    end = end or start + timedelta(days=2 if section == DAY_AHEAD else 3)
    if values is None:
        values = {i: 500 + 10 * (i % 24) + i // 24 for i in range(1, 49)} if section == DAY_AHEAD else {1: 600}
    points = ''.join(f'<Point><position>{p}</position><quantity>{v}</quantity></Point>' for p, v in values.items())

    def utc(t):
        return t.astimezone(timezone.utc).strftime('%Y-%m-%dT%H:%MZ')
    return (
        '<Publication_MarketDocument xmlns="urn:x"><TimeSeries>'
        f'<in_Domain.mRID>{lookup_area(in_zone).code}</in_Domain.mRID>'
        f'<out_Domain.mRID>{lookup_area(out_zone).code}</out_Domain.mRID>'
        f'<quantity_Measure_Unit.name>{unit}</quantity_Measure_Unit.name><curveType>{curve}</curveType>'
        f'<Period><timeInterval><start>{utc(start)}</start><end>{utc(end)}</end></timeInterval>'
        f"<resolution>{resolution or ('PT60M' if section == DAY_AHEAD else 'P1D')}</resolution>{points}"
        '</Period></TimeSeries></Publication_MarketDocument>')


def http_error(status):
    response = requests.Response()
    response.status_code = status
    return requests.HTTPError('x', response=response)


async def collect(answers=None, now=EVENING, default=None):
    """Collect with canned answers: {(direction, section): xml or an exception}."""
    asked = []

    def query(self, direction, section, start):
        asked.append((direction, section))
        answer = (answers or {}).get((direction, section), default or xml(direction, section))
        if isinstance(answer, Exception):
            raise answer
        return answer

    class Clock(datetime):
        @classmethod
        def now(cls, tz=None):
            return now

    async def no_sleep(_):
        return None

    collector = EntsoeCapacityCollector(api_key='test')
    with patch.object(EntsoeCapacityCollector, '_query', query), patch.object(ec, 'datetime', Clock), \
            patch('collectors.base.asyncio.sleep', no_sleep):
        dataset = await collector.collect(SLOT, SLOT + timedelta(days=14))
    return dataset, asked, collector


def issues(dataset):
    return {i['check_name']: i for i in dataset.metadata.get('collector_quality_issues', [])}


# --- a normal evening -------------------------------------------------------------------

@pytest.mark.asyncio
async def test_a_full_evening_is_clean_and_complete():
    dataset, asked, _ = await collect()
    assert sorted(asked) == sorted(KEYS)
    assert list(dataset.data) == list(DIRECTIONS)
    assert all(len(s[DAY_AHEAD]) == 48 and len(s[WEEK_AHEAD]) == 3 for s in dataset.data.values())
    assert min(dataset.data['BE_to_NL'][DAY_AHEAD]) == '2027-01-01T00:00:00+01:00'
    assert not issues(dataset)
    report = validate_dataset(dataset, 'border_capacity')
    assert report.issues == [], [i.message for i in report.issues]


# --- C1: when was it fetched ------------------------------------------------------------

@pytest.mark.asyncio
async def test_c1_every_series_carries_its_fetch_time():
    dataset, _, _ = await collect()
    rows = dataset.metadata['requests']
    assert len(rows) == 20 and {r['fetched_at'] for r in rows} == {'2027-01-01T19:35:00+01:00'}


@pytest.mark.asyncio
@pytest.mark.parametrize('now, late', [
    (datetime(2027, 1, 1, 23, 59, tzinfo=AMS), False),
    (datetime(2027, 1, 2, 0, 0, tzinfo=AMS), True),
    (datetime(2027, 1, 2, 8, 31, tzinfo=AMS), True),
])
async def test_c1_a_fetch_after_the_evening_is_flagged(now, late):
    dataset, _, _ = await collect(now=now)
    assert ('late_fetch' in issues(dataset)) == late


@pytest.fixture
def evening(tmp_path, monkeypatch):
    path = tmp_path / 'capacity_evening.json'
    monkeypatch.setenv('EDH_CAPACITY_CACHE', str(path))
    return path


NIGHT = datetime(2027, 1, 2, 4, 31, tzinfo=AMS)


@pytest.mark.asyncio
async def test_c1_a_held_slot_keeps_its_evening_values(evening):
    """Late prices hold a slot until 04:30; the clone is reset in between (slots 12-18 and 12-19)."""
    first, _, _ = await collect()
    second, asked, _ = await collect(now=NIGHT, default=http_error(503))
    assert asked == [] and second.data == first.data
    assert {r['fetched_at'] for r in second.metadata['requests']} == {EVENING.isoformat()}
    assert not issues(second)


@pytest.mark.asyncio
@pytest.mark.parametrize('not_whole', [
    http_error(400), '<html>', xml('NL_to_BE', DAY_AHEAD, end=SLOT + timedelta(days=1)),
    xml('NL_to_BE', DAY_AHEAD, {1: 5, 9: 6, 48: 7}, curve='A01')])   # the last one has holes
async def test_c1_what_is_not_whole_is_asked_again(evening, not_whole):
    key = ('NL_to_BE', DAY_AHEAD)
    await collect({key: not_whole})
    second, asked, _ = await collect(now=NIGHT)
    assert asked == [key]
    assert issues(second)['late_fetch']['details']['series'] == ['NL_to_BE day_ahead']


@pytest.mark.asyncio
async def test_c1_a_partial_evening_answer_is_better_than_none(evening):
    key = ('NL_to_BE', DAY_AHEAD)
    await collect({key: xml(*key, end=SLOT + timedelta(days=1))})
    second, asked, _ = await collect(now=NIGHT, default=http_error(503))
    assert set(asked) == {key} and len(second.data['NL_to_BE'][DAY_AHEAD]) == 24
    assert list(issues(second)) == ['short_horizon']


@pytest.mark.asyncio
async def test_c1_another_evening_is_never_reused(evening):
    await collect()
    saved = json.loads(evening.read_text())
    assert len(saved['answers']) == 20
    evening.write_text(json.dumps({**saved, 'slot': '2026-12-31T00:00:00+01:00'}))
    _, asked, _ = await collect()
    assert len(asked) == 20


@pytest.mark.asyncio
@pytest.mark.parametrize('content', ['', '{"slot": 1}', '[]'] + [
    json.dumps({'slot': SLOT.isoformat(), 'answers': [
        {'direction': 'NL_to_BE', 'section': DAY_AHEAD, 'xml': x, 'fetched_at': t}]})
    for x, t in ((None, EVENING.isoformat()), (xml('NL_to_BE', DAY_AHEAD), '2027-01-01T19:35:00'))])
async def test_c1_a_damaged_file_is_ignored(evening, content):
    evening.write_text(content)
    dataset, asked, _ = await collect()
    assert len(asked) == 20 and not issues(dataset)


# --- C2: missing is not 0 ---------------------------------------------------------------

@pytest.mark.asyncio
async def test_c2_a_failed_series_is_absent_named_and_gives_its_reason():
    dataset, asked, _ = await collect({('BE_to_NL', DAY_AHEAD): http_error(599)})
    assert DAY_AHEAD not in dataset.data['BE_to_NL'] and WEEK_AHEAD in dataset.data['BE_to_NL']
    assert asked.count(('BE_to_NL', DAY_AHEAD)) == 6   # a passing gateway error is retried, in two rounds
    found = issues(dataset)
    assert found['series_completeness']['details']['missing'] == ['BE_to_NL day_ahead']
    assert found['partial_fetch_failed']['details']['http_status'] == 599


@pytest.mark.asyncio
async def test_c2_no_data_is_told_apart_from_failure_and_not_retried():
    key = ('GB_to_NL', WEEK_AHEAD)
    dataset, asked, _ = await collect({key: NoMatchingDataError()})
    assert asked.count(key) == 1
    assert 'partial_fetch_failed' not in issues(dataset) and 'series_completeness' in issues(dataset)
    row = next(r for r in dataset.metadata['requests'] if (r['direction'], r['section']) == key)
    assert row['status'] == 'no_data'


def test_c2_a_real_zero_stays_zero():
    values, _ = parse_capacity(saved('A01_NL_DE_LU'), 'NL', 'DE_LU', DAY_AHEAD)
    assert values[SLOT] == 0.0


# --- C3: repeated values are left out of the answer ----------------------------------------

def test_c3_one_point_for_two_days_is_filled_to_the_end_and_no_further():
    values, reach = parse_capacity(saved('A01_DK_1_NL'), 'DK_1', 'NL', DAY_AHEAD)
    assert len(values) == 48 and set(values.values()) == {700.0}
    assert max(values) == SLOT + timedelta(hours=47) and reach == SLOT + timedelta(days=2)


def test_c3_filling_takes_the_last_value_before():
    values, _ = parse_capacity(xml('BE_to_NL', DAY_AHEAD, {1: 5, 4: 7}), 'BE', 'NL', DAY_AHEAD)
    assert [values[SLOT + timedelta(hours=h)] for h in (0, 2, 3, 47)] == [5, 5, 7, 7]


def test_c3_another_curve_type_leaves_holes():
    values, _ = parse_capacity(xml('BE_to_NL', DAY_AHEAD, {1: 5, 4: 7}, curve='A01'), 'BE', 'NL', DAY_AHEAD)
    assert sorted(values) == [SLOT, SLOT + timedelta(hours=3)]


@pytest.mark.parametrize('day, hours', [(datetime(2027, 3, 28, tzinfo=AMS), 47), (datetime(2027, 10, 31, tzinfo=AMS), 49)])
def test_c3_clock_change(day, hours):
    """Ends of local days, so the period is 23 + 24 or 25 + 24 hours."""
    end = day + timedelta(days=2)
    values, _ = parse_capacity(xml('BE_to_NL', DAY_AHEAD, {1: 5}, start=day, end=end), 'BE', 'NL', DAY_AHEAD)
    assert len({t.astimezone(AMS).isoformat() for t in values}) == hours
    weekly, _ = parse_capacity(xml('BE_to_NL', WEEK_AHEAD, {1: 5}, start=day, end=end), 'BE', 'NL', WEEK_AHEAD)
    assert [t.astimezone(AMS).hour for t in weekly] == [0, 0]


# --- C4, C5: how far does it reach ---------------------------------------------------------

@pytest.mark.asyncio
async def test_c4_tomorrow_missing_is_flagged_per_direction():
    key = ('NL_to_BE', DAY_AHEAD)
    dataset, _, _ = await collect({key: xml(*key, end=SLOT + timedelta(days=1))})
    assert issues(dataset)['short_horizon']['details']['reaches_until'] == {
        'NL_to_BE day_ahead': '2027-01-02T00:00:00+01:00'}


@pytest.mark.asyncio
@pytest.mark.parametrize('values, curve, check', [
    ({i: 500 + i for i in range(1, 31)}, 'A01', 'short_horizon'),   # the period says two days, the points stop
    ({i: 500 + i for i in range(20, 49)}, 'A03', 'late_start'),     # nothing to repeat before the first point
])
async def test_c4_a_half_filled_period_is_not_taken_for_whole(values, curve, check):
    key = ('NL_to_BE', DAY_AHEAD)
    dataset, _, _ = await collect({key: xml(*key, values=values, curve=curve)})
    assert list(issues(dataset)) == [check]


@pytest.mark.asyncio
@pytest.mark.parametrize('days, short', [(3, False), (2, True)])   # Friday: 3 days = to Sunday night
async def test_c5_week_ahead_must_cover_the_running_week(days, short):
    key = ('NL_to_BE', WEEK_AHEAD)
    dataset, _, _ = await collect({key: xml(*key, end=SLOT + timedelta(days=days))})
    assert ('short_horizon' in issues(dataset)) == short
    row = next(r for r in dataset.metadata['requests'] if (r['direction'], r['section']) == key)
    assert row['reaches_until'] == (SLOT + timedelta(days=days)).isoformat()


# --- C6, C7: the right direction, unit and section --------------------------------------------

def test_c6_directions_are_not_swapped():
    to_nl, _ = parse_capacity(saved('A01_DE_LU_NL'), 'DE_LU', 'NL', DAY_AHEAD)
    from_nl, _ = parse_capacity(saved('A01_NL_DE_LU'), 'NL', 'DE_LU', DAY_AHEAD)
    assert (to_nl[SLOT], from_nl[SLOT]) == (1623.0, 0.0)


def test_c6_the_request_asks_out_of_the_first_zone():
    with patch('entsoe.entsoe.EntsoeRawClient._base_request') as request:
        EntsoeCapacityCollector(api_key='test')._query('NL_to_DE_LU', DAY_AHEAD, SLOT)
    params = request.call_args.kwargs['params']
    assert params['out_Domain'] == lookup_area('NL').code and params['in_Domain'] == lookup_area('DE_LU').code
    assert params['contract_MarketAgreement.Type'] == 'A01'


@pytest.mark.parametrize('answer, section', [
    (saved('A01_DE_LU_NL'), DAY_AHEAD),                                       # the other direction
    (saved('A02_NL_DE_LU'), DAY_AHEAD),                                       # C7: daily in the hourly section
    (saved('A01_NL_DE_LU'), WEEK_AHEAD),                                      # C7: hourly in the daily section
    (xml('NL_to_DE_LU', DAY_AHEAD, unit='KWT'), DAY_AHEAD),
    (xml('NL_to_DE_LU', DAY_AHEAD, values={}), DAY_AHEAD),
])
def test_c6_c7_a_wrong_answer_is_refused(answer, section):
    with pytest.raises(ValueError):
        parse_capacity(answer, 'NL', 'DE_LU', section)


@pytest.mark.asyncio
@pytest.mark.parametrize('bad', ['<html>gateway', saved('A01_DE_LU_NL')])
async def test_one_unusable_answer_does_not_cost_the_others(bad):
    dataset, _, _ = await collect({('NL_to_DE_LU', DAY_AHEAD): bad})
    assert sum(len(s) for s in dataset.data.values()) == 19
    assert {'unusable_answer', 'series_completeness'} <= set(issues(dataset))


# --- C8: never at the cost of the prices or the publish ----------------------------------------

def test_c8_runs_after_every_other_entsoe_request():
    """A dead host here opens the shared breaker, so nothing that matters may come after it."""
    main = next(n for n in ast.parse((ROOT / 'data_fetcher.py').read_text()).body
                if isinstance(n, ast.AsyncFunctionDef) and n.name == 'main')
    calls = {}
    for node in ast.walk(main):
        if isinstance(node, ast.Call) and ast.unparse(node.func).endswith('_collector.collect') \
                or isinstance(node, ast.Call) and ast.unparse(node.func).endswith('_collector_de.collect'):
            calls.setdefault(ast.unparse(node.func).split('.')[0], []).append(node.lineno)
    ours = calls.pop('entsoe_capacity_collector')
    others = [line for name, lines in calls.items() if name.startswith('entsoe') for line in lines]
    assert len(ours) == 1 and len(others) >= 10   # eight feeds and two price retries
    assert ours[0] > max(others)


@pytest.mark.asyncio
async def test_c8_a_dead_host_gives_no_feed_and_stops_asking():
    dataset, asked, collector = await collect(default=http_error(503))
    assert dataset is None and not collector.last_run_no_upstream_data
    assert collector.last_error['http_status'] == 503
    assert get_host_breaker(ENTSOE_API_HOST).is_open and len(asked) < 30   # 60 without the breaker


@pytest.mark.asyncio
async def test_c8_nothing_published_is_not_a_failure():
    dataset, asked, collector = await collect(default=NoMatchingDataError())
    assert dataset is None and collector.last_run_no_upstream_data and len(asked) == 20


def test_c8_a_hanging_host_costs_no_more_than_the_budget_not_even_at_exit():
    """asyncio.run() waits for asyncio's own worker threads, so a hanging request in one of those
    would hold up the whole run after everything is saved."""
    hang, asked = threading.Event(), []

    def query(self, direction, section, start):
        asked.append(direction)
        if len(asked) > 3:
            hang.wait(6)
        return xml(direction, section)

    began = time.monotonic()
    with patch.object(EntsoeCapacityCollector, '_query', query), patch.object(ec, 'TIME_BUDGET_SECONDS', 0.3):
        dataset = ec.asyncio.run(EntsoeCapacityCollector(api_key='test').collect(SLOT, SLOT + timedelta(days=14)))
    took = time.monotonic() - began
    hang.set()
    assert took < 3
    assert sum(len(s) for s in dataset.data.values()) == 3
    assert len(issues(dataset)['series_completeness']['details']['missing']) == 17


@pytest.mark.asyncio
@pytest.mark.parametrize('already_open', [False, True])
async def test_c8_a_host_that_recovers_still_gives_the_whole_feed(already_open):
    """A short outage opens the breaker, which then refuses what is left."""
    breaker = get_host_breaker(ENTSOE_API_HOST)
    if already_open:
        for _ in range(breaker.failure_threshold):
            breaker.record_failure()
    down = [not already_open]
    pauses = []

    def query(self, direction, section, start):
        if down[0]:
            raise http_error(503)
        return xml(direction, section)

    async def sleep(seconds):
        if seconds > breaker.cooldown_seconds:   # our wait, not a retry's
            pauses.append(seconds)
            down[0] = False
            breaker.opened_at -= seconds

    with patch.object(EntsoeCapacityCollector, '_query', query), patch('collectors.base.asyncio.sleep', sleep):
        dataset = await EntsoeCapacityCollector(api_key='test').collect(SLOT, SLOT + timedelta(days=14))
    assert len(pauses) == 1
    assert sum(len(s) for s in dataset.data.values()) == 20
    assert {'series_completeness', 'partial_fetch_failed'}.isdisjoint(issues(dataset))


@pytest.mark.asyncio
@pytest.mark.parametrize('probe_answer', [NoMatchingDataError(), http_error(400)])
async def test_c8_a_probe_without_data_still_shows_the_host_is_back(probe_answer):
    breaker = get_host_breaker(ENTSOE_API_HOST)
    for _ in range(breaker.failure_threshold):
        breaker.record_failure()

    def query(self, direction, section, start):
        if (direction, section) == (list(DIRECTIONS)[0], DAY_AHEAD):
            raise probe_answer
        return xml(direction, section)

    async def sleep(seconds):
        breaker.opened_at -= seconds

    with patch.object(EntsoeCapacityCollector, '_query', query), patch('collectors.base.asyncio.sleep', sleep):
        dataset = await EntsoeCapacityCollector(api_key='test').collect(SLOT, SLOT + timedelta(days=14))
    assert sum(len(s) for s in dataset.data.values()) == 19


@pytest.mark.asyncio
async def test_c8_no_set_of_lost_series_blocks_the_other_feeds():
    full, _, _ = await collect()
    for lost in ([KEYS[0]], KEYS[:2], KEYS[::2], KEYS[1:]):
        short, _, _ = await collect({k: http_error(400) for k in lost})
        for before, after in ((full, short), (short, full)):
            sides = [{'feeds': {'border_capacity.json': {'shape_signature': compute_shape_signature(d.to_dict())}}}
                     for d in (before, after)]
            changed = [{'feed': 'border_capacity.json', 'previous_hash': 'a', 'current_hash': 'b'}]
            drift, enforced = _partition_member_drift(changed, *sides)
            assert drift and not enforced, lost
        assert validate_dataset(short, 'border_capacity').status != 'critical'


# --- C9, C10: the general checks -----------------------------------------------------------------

def checks(dataset):
    return {i.check_name for i in validate_dataset(dataset, 'border_capacity').issues}


@pytest.mark.asyncio
@pytest.mark.parametrize('direction, stuck', [
    ('NL_to_DK_1', False), ('NO_2_to_NL', False), ('GB_to_NL', False),
    ('DE_LU_to_NL', True), ('NL_to_BE', True),   # as ENTSO-E served until 2026-02-18
])
async def test_c9_a_constant_cable_is_normal_a_constant_border_is_not(direction, stuck):
    dataset, _, _ = await collect({(direction, DAY_AHEAD): xml(direction, DAY_AHEAD, {1: 618})})
    assert ('stuck_series' in checks(dataset)) == stuck


@pytest.mark.asyncio
async def test_c9_two_constant_weeks_are_normal():
    key = ('NL_to_BE', WEEK_AHEAD)
    dataset, _, _ = await collect({key: xml(*key, end=SLOT + timedelta(days=14))})
    assert len(dataset.data['NL_to_BE'][WEEK_AHEAD]) == 14 and 'stuck_series' not in checks(dataset)


def test_c5_the_span_check_leaves_week_ahead_to_the_collector():
    ours = {m for f, m in SPAN_TOLERANCE_DAYS if f == 'border_capacity.json'}
    assert ours == {f'{d}/week_ahead' for d in DIRECTIONS}


@pytest.mark.asyncio
@pytest.mark.parametrize('direction', DIRECTIONS)
async def test_c10_impossible_values(direction):
    for factor, bad in ((1, False), (1000, True), (-1, True)):
        values = {i: factor * (600 + i) for i in range(1, 49)}
        dataset, _, _ = await collect({(direction, DAY_AHEAD): xml(direction, DAY_AHEAD, values)})
        assert ('value_range' in checks(dataset)) == bad
