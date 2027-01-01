"""
ENTSO-E border capacity (A61), day-ahead and week-ahead, for the five NL borders (#112).

ENTSO-E gives no publish time for these values, so what was known on an evening can only be
learned by asking on that evening: a missed night is lost. Hence the fetch time per request in
`metadata.requests`. Failure modes (C1-C10): memory/work-items/entsoe-capacity-outages.md.

Published shape, always with all ten directions so that a lost one warns and never blocks
(NESTED_SERIES_FEEDS in scripts/detect_schema_drift.py):

    {'NL_to_DE_LU': {'day_ahead':  {'2027-01-01T00:00:00+01:00': 1623.0, ...},   # as served, hourly
                     'week_ahead': {'2027-01-01T00:00:00+01:00': 1468.0, ...}},  # one per local day
     'DE_LU_to_NL': {}, ...}                                                     # nothing delivered

0 MW is a real value. A value that was not delivered is absent, never 0.

File: collectors/entsoe_capacity.py
Created: 2027-01-01
"""

import asyncio
import json
import os
import re
import threading
import xml.etree.ElementTree as ET
from dataclasses import dataclass
from datetime import datetime, timedelta, timezone
from typing import Any, Callable, Dict, List, Optional, Tuple
from zoneinfo import ZoneInfo

import pandas as pd
from entsoe.entsoe import EntsoeRawClient
from entsoe.mappings import lookup_area

from collectors._entsoe_shared import ENTSOE_API_HOST, ENTSOE_BENIGN_EXCEPTIONS
from collectors._host_breaker import get_host_breaker
from collectors._http_classifier import raise_if_permanent
from collectors.base import BaseCollector, NonRetryableError, UpstreamNoDataError

AMSTERDAM = ZoneInfo('Europe/Amsterdam')
NEIGHBOURS = ('DE_LU', 'BE', 'NO_2', 'GB', 'DK_1')
# {'NL_to_DE_LU': ('NL', 'DE_LU'), ...}: capacity from the first zone to the second.
DIRECTIONS: Dict[str, Tuple[str, str]] = {
    f'{a}_to_{b}': (a, b) for z in NEIGHBOURS for a, b in (('NL', z), (z, 'NL'))
}
DAY_AHEAD, WEEK_AHEAD = 'day_ahead', 'week_ahead'
# Resolutions each section may hold, so that the two never mix.
RESOLUTIONS = {DAY_AHEAD: ('PT60M', 'PT30M', 'PT15M'), WEEK_AHEAD: ('P1D',)}
DAY_AHEAD_DAYS = 2     # D and D+1
WEEK_AHEAD_DAYS = 14   # to the end of next week, counted from any weekday

CONCURRENT_REQUESTS = 4          # an answer takes about 17 s, so 20 take about 90 s
REQUEST_TIMEOUT_SECONDS = 60
TIME_BUDGET_SECONDS = 300        # of the daily run's 45 minutes
EVENING_CACHE_ENV = 'EDH_CAPACITY_CACHE'   # set by scripts/run_collection.sh


@dataclass
class Answer:
    xml: str
    fetched_at: datetime


async def _in_daemon_thread(call: Callable[[], str]) -> str:
    """Run a blocking call so that an abandoned one cannot hold up the end of the process:
    asyncio waits for its own worker threads on exit, and a slow-trickling answer has no timeout."""
    loop = asyncio.get_running_loop()
    future = loop.create_future()

    def finish(setter: str, value: Any) -> None:
        if not future.done():
            getattr(future, setter)(value)

    def work() -> None:
        try:
            outcome = ('set_result', call())
        except Exception as e:
            outcome = ('set_exception', e)
        try:
            loop.call_soon_threadsafe(finish, *outcome)
        except RuntimeError:
            pass   # the loop has closed: nobody is waiting any more

    threading.Thread(target=work, daemon=True).start()
    return await future


def _least_reach(section: str, start: datetime) -> datetime:
    """Day-ahead must cover D+1. Week-ahead must cover the running week, to Sunday night: the least
    ENTSO-E served on the first days seen. What is normal per weekday, `metadata.requests` shows."""
    midnight = start.astimezone(AMSTERDAM).replace(hour=0, minute=0, second=0, microsecond=0)
    return midnight + timedelta(days=DAY_AHEAD_DAYS if section == DAY_AHEAD else 7 - midnight.weekday())


def _local(tag: str) -> str:
    return tag.rsplit('}', 1)[-1]


def _child(node: ET.Element, name: str) -> Optional[ET.Element]:
    return next((c for c in node if _local(c.tag) == name), None)


def _text(node: ET.Element, name: str) -> str:
    child = _child(node, name)
    if child is None or not (child.text or '').strip():
        raise ValueError(f'answer has no {name}')
    return child.text.strip()


def _utc(text: str) -> datetime:
    return datetime.strptime(text, '%Y-%m-%dT%H:%MZ').replace(tzinfo=timezone.utc)


def _steps(start: datetime, end: datetime, resolution: str) -> List[datetime]:
    """Start of every interval in [start, end). Days are local days: 23 or 25 hours at a clock change."""
    if resolution == 'P1D':
        day = start.astimezone(AMSTERDAM)
        step = timedelta(days=1)   # wall-clock arithmetic within one zone
    else:
        day = start
        step = timedelta(minutes=int(re.fullmatch(r'PT(\d+)M', resolution).group(1)))
    out = []
    while day < end:
        out.append(day)
        day += step
    return out


def parse_capacity(xml: str, out_zone: str, in_zone: str, section: str) -> Tuple[Dict[datetime, float], datetime]:
    """({interval start: MW}, end of the last interval with a value) of one A61 answer.

    Raises ValueError when the answer is for another direction, unit or resolution than asked.
    Curve type A03 leaves out a value equal to the one before it, so those are filled, but only
    inside the answer's own period. In any other curve a left-out position stays missing.
    """
    values: Dict[datetime, float] = {}
    reach: Optional[datetime] = None
    for series in (n for n in ET.fromstring(xml) if _local(n.tag) == 'TimeSeries'):
        got = (_text(series, 'out_Domain.mRID'), _text(series, 'in_Domain.mRID'))
        if got != (lookup_area(out_zone).code, lookup_area(in_zone).code):
            raise ValueError(f'answer is for another direction: {got[0]} to {got[1]}')
        unit = _text(series, 'quantity_Measure_Unit.name')
        if unit != 'MAW':
            raise ValueError(f'answer is in {unit}, not MAW')
        repeats_left_out = _text(series, 'curveType') == 'A03'
        for period in (n for n in series if _local(n.tag) == 'Period'):
            resolution = _text(period, 'resolution')
            if resolution not in RESOLUTIONS[section]:
                raise ValueError(f'{section} answer has resolution {resolution}')
            interval = _child(period, 'timeInterval')
            if interval is None:
                raise ValueError('answer has no timeInterval')
            start, end = _utc(_text(interval, 'start')), _utc(_text(interval, 'end'))
            points = {int(_text(p, 'position')): float(_text(p, 'quantity'))
                      for p in period if _local(p.tag) == 'Point'}
            last = None
            steps = _steps(start, end, resolution)
            for position, (when, until) in enumerate(zip(steps, steps[1:] + [end]), start=1):
                value = points.get(position, last if repeats_left_out else None)
                if value is None:
                    continue
                if values.get(when, value) != value:
                    raise ValueError(f'answer has two values for {when.isoformat()}')
                values[when] = last = value
                reach = max(reach or until, until)
    if not values or reach is None:
        raise ValueError('answer holds no values')
    return values, reach


def _is_whole(values: Dict[datetime, float], reach: datetime, section: str, start: datetime) -> bool:
    """Starts on time, reaches far enough and, for day-ahead, has no hole."""
    times = sorted(t for t in values if t >= start)
    if not times or times[0] > start or reach < _least_reach(section, start):
        return False
    steps = {b - a for a, b in zip(times, times[1:] + [reach])}
    return section == WEEK_AHEAD or len(steps) == 1


class EntsoeCapacityCollector(BaseCollector):
    """Day-ahead and week-ahead capacity per direction. Run it after every other ENTSO-E feed:
    its 20 slow requests share their circuit breaker, and the prices matter more."""

    def __init__(self, api_key: str, **kwargs):
        super().__init__(
            name='EntsoeCapacityCollector',
            data_type='border_capacity',
            source='ENTSO-E Transparency Platform (A61)',
            units='MW',
            host_breaker_key=ENTSOE_API_HOST,
            **kwargs,
        )
        self.api_key = api_key
        self._requests: Dict[Tuple[str, str], Dict[str, str]] = {}
        self._series: Dict[Tuple[str, str], Tuple[datetime, datetime]] = {}   # first value, reach
        self._fetched: Dict[Tuple[str, str], datetime] = {}

    def _query(self, direction: str, section: str, start: datetime) -> str:
        """One request, blocking. Its own client, since a session is not shared between threads."""
        out_zone, in_zone = DIRECTIONS[direction]
        # One try: the client would wait 60 s between its own; `_retry_single` retries instead.
        client = EntsoeRawClient(api_key=self.api_key, retry_count=1, retry_delay=0,
                                 timeout=REQUEST_TIMEOUT_SECONDS)
        query, days = (
            (client.query_net_transfer_capacity_dayahead, DAY_AHEAD_DAYS) if section == DAY_AHEAD
            else (client.query_net_transfer_capacity_weekahead, WEEK_AHEAD_DAYS))
        return query(out_zone, in_zone, pd.Timestamp(start), pd.Timestamp(start + timedelta(days=days)))

    async def _fetch_raw_data(self, start_time: datetime, end_time: datetime, **kwargs
                              ) -> Dict[Tuple[str, str], Answer]:
        """All 20 answers that arrive within the time budget. Every lost one is filed as an issue."""
        wanted = [(d, s) for s in (DAY_AHEAD, WEEK_AHEAD) for d in DIRECTIONS]
        self._requests = {key: {'direction': key[0], 'section': key[1], 'status': 'failed',
                                'fetched_at': '', 'reaches_until': ''} for key in wanted}
        self._series, self._fetched = {}, {}
        answers, partial = self._load_evening(start_time)
        errors: Dict[Tuple[str, str], BaseException] = {}
        final = set()   # lost for good: no data, or a permanent refusal
        gate = asyncio.Semaphore(CONCURRENT_REQUESTS)
        clock = asyncio.get_running_loop().time
        deadline = clock() + TIME_BUDGET_SECONDS

        async def fetch(key: Tuple[str, str]) -> None:
            async def query() -> str:
                try:
                    return await _in_daemon_thread(lambda: self._query(*key, start_time))
                except ENTSOE_BENIGN_EXCEPTIONS:
                    self._requests[key]['status'] = 'no_data'
                    final.add(key)
                    raise
                except Exception as e:
                    errors[key] = e
                    try:
                        raise_if_permanent(e, context=self.name)
                    except NonRetryableError:
                        final.add(key)
                        raise
                    raise

            async with gate:
                xml = await self._retry_single(query, non_host_exceptions=ENTSOE_BENIGN_EXCEPTIONS)
            if xml is not None:
                answers[key] = Answer(xml, datetime.now(AMSTERDAM))

        async def fetch_all(keys) -> None:
            tasks = [asyncio.create_task(fetch(key)) for key in keys]
            if not tasks:
                return
            _, late = await asyncio.wait(tasks, timeout=max(0.0, deadline - clock()))
            for task in late:
                task.cancel()
            await asyncio.gather(*tasks, return_exceptions=True)

        def still_lost():
            return [k for k in wanted if k not in answers and k not in final]

        await fetch_all(still_lost())
        # A short outage opens the host breaker, maybe before our first request, and it then
        # refuses the rest. Wait it out once; one request probes before the others follow.
        breaker = get_host_breaker(ENTSOE_API_HOST)
        pause = breaker.cooldown_seconds + 1
        if still_lost() and deadline - clock() > pause:
            await asyncio.sleep(pause)
            if breaker.is_open:
                probe = still_lost()[0]
                await fetch_all([probe])
                if probe in final:   # "no data" or a refusal is an answer: the host is back
                    breaker.record_success()
            if not breaker.is_open:
                await fetch_all(still_lost())
        answers = {**partial, **answers}
        self._save_evening(answers, start_time)

        empty = [k for k in wanted if k not in answers and self._requests[k]['status'] == 'no_data']
        if len(empty) == len(wanted):
            raise UpstreamNoDataError('ENTSO-E has no border capacity for this window')
        if not answers:
            # Each request had its own retries; the whole round again would only hammer the host.
            raise NonRetryableError('No border capacity answer from ENTSO-E') from next(
                iter(errors.values()), None)
        for key in wanted:
            if key not in answers and key not in empty:
                self._record_swallowed_error(
                    '{} {}'.format(*key),
                    errors.get(key) or TimeoutError('time budget spent or host breaker open'))
        return answers

    def _load_evening(self, start_time: datetime):
        """(whole, partial) answers that an earlier run of this slot kept. Never raises.

        A slot held for late prices is collected again every hour, and its evening values cannot
        be asked for again. Partial ones are asked for again, and used when that fails."""
        whole: Dict[Tuple[str, str], Answer] = {}
        partial: Dict[Tuple[str, str], Answer] = {}
        path = os.environ.get(EVENING_CACHE_ENV)
        if not path or not os.path.exists(path):
            return whole, partial
        try:
            with open(path) as fh:
                saved = json.load(fh)
            if saved['slot'] != start_time.isoformat():
                return whole, partial
            for a in saved['answers']:
                answer = Answer(a['xml'], datetime.fromisoformat(a['fetched_at']))
                if answer.fetched_at.tzinfo is None:
                    raise ValueError('fetch time has no zone')
                values, reach = parse_capacity(answer.xml, *DIRECTIONS[a['direction']], a['section'])
                kept = whole if _is_whole(values, reach, a['section'], start_time) else partial
                kept[a['direction'], a['section']] = answer
            return whole, partial
        except Exception as e:
            self.logger.warning(f'Saved capacity is unreadable ({type(e).__name__}); fetching again')
            return {}, {}

    def _save_evening(self, answers: Dict[Tuple[str, str], Answer], start_time: datetime) -> None:
        """Keep every usable answer for a later run of this slot. Never raises."""
        path = os.environ.get(EVENING_CACHE_ENV)
        if not path:
            return
        try:
            kept = []
            for (direction, section), answer in answers.items():
                try:
                    parse_capacity(answer.xml, *DIRECTIONS[direction], section)
                except (ValueError, ET.ParseError):
                    continue
                kept.append({'direction': direction, 'section': section, 'xml': answer.xml,
                             'fetched_at': answer.fetched_at.isoformat()})
            with open(f'{path}.tmp', 'w') as fh:
                json.dump({'slot': start_time.isoformat(), 'answers': kept}, fh)
            os.replace(f'{path}.tmp', path)
        except Exception as e:
            self.logger.warning(f'Could not keep the capacity answers: {type(e).__name__}')

    def _parse_response(self, raw_data: Dict[Tuple[str, str], Answer], start_time: datetime,
                        end_time: datetime) -> Dict[str, Dict[str, Dict[str, float]]]:
        data: Dict[str, Dict[str, Dict[str, float]]] = {d: {} for d in DIRECTIONS}
        first_error: Optional[Exception] = None
        for key, answer in raw_data.items():
            direction, section = key
            try:
                values, reach = parse_capacity(answer.xml, *DIRECTIONS[direction], section)
                series = {when.astimezone(AMSTERDAM).isoformat(): mw
                          for when, mw in sorted(values.items()) if when >= start_time}
                if not series:
                    raise ValueError('answer holds no values from the slot day on')
            except (ValueError, ET.ParseError) as e:
                first_error = first_error or e
                self.logger.warning(f'{direction} {section}: {e}')
                self._requests[key]['status'] = 'unusable'
                self._add_quality_issue(
                    'unusable_answer', 'warning',
                    f'{self.name}: {direction} {section} left out: {e}',
                    {'direction': direction, 'section': section})
                continue
            data[direction][section] = series
            self._series[key] = (datetime.fromisoformat(next(iter(series))), reach)
            self._fetched[key] = answer.fetched_at
            self._requests[key].update(
                status='ok',
                fetched_at=answer.fetched_at.isoformat(timespec='seconds'),
                reaches_until=reach.astimezone(AMSTERDAM).isoformat())
        if not any(data.values()):
            raise ValueError(f'No usable border capacity answer: {first_error}')
        return data

    def _normalize_timestamps(self, data):
        """Already Amsterdam time, from `_parse_response`."""
        return data

    def _validate_data(self, data, start_time: datetime, end_time: datetime) -> Tuple[bool, List[str]]:
        """Files what the general checks cannot see: lost series, late start, short reach, late fetch.
        Holes in between are for `series_gaps`."""
        before = len(self._collector_quality_issues)

        missing = [f'{d} {s}' for (d, s), r in self._requests.items() if r['status'] != 'ok']
        if missing:
            self._add_quality_issue(
                'series_completeness', 'warning',
                f"{len(missing)} of {len(self._requests)} capacity series not delivered: "
                f"{', '.join(missing)}", {'missing': missing})

        midnight = start_time.astimezone(AMSTERDAM).replace(hour=0, minute=0, second=0, microsecond=0)
        behind = {f'{d} {s}': first.isoformat() for (d, s), (first, _) in self._series.items()
                  if first > midnight}
        if behind:
            self._add_quality_issue(
                'late_start', 'warning',
                f"{len(behind)} capacity series start late: "
                + ', '.join(f'{k} at {v}' for k, v in behind.items()), {'starts_at': behind})

        short = {f'{d} {s}': r.astimezone(AMSTERDAM).isoformat()
                 for (d, s), (_, r) in self._series.items() if r < _least_reach(s, start_time)}
        if short:
            self._add_quality_issue(
                'short_horizon', 'warning',
                f"{len(short)} capacity series stop early: "
                + ', '.join(f'{k} at {v}' for k, v in short.items()), {'reaches_until': short})

        # After the slot's evening these are no longer values "as known the evening before".
        late = [f'{d} {s}' for (d, s), t in self._fetched.items() if t >= midnight + timedelta(days=1)]
        if late:
            self._add_quality_issue(
                'late_fetch', 'warning',
                f'{len(late)} capacity series fetched after the evening of {midnight.date()}: '
                'not what was known that evening', {'series': late})

        warnings = [i['message'] for i in self._collector_quality_issues[before:]]
        return not warnings, warnings

    def _get_metadata(self, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        metadata = super()._get_metadata(start_time, end_time)
        metadata.update({
            'document_type': 'A61',
            'direction_convention': 'A_to_B = capacity from zone A to zone B',
            'missing_values': 'absent, never 0; 0 MW is a real value',
            'resolution': {DAY_AHEAD: 'as served, normally hourly', WEEK_AHEAD: 'one value per local day'},
            # One row per request, always all 20 and always text, so the shape never moves.
            'requests': [dict(r) for r in self._requests.values()],
        })
        return metadata
