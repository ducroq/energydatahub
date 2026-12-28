"""
NED.nl extended forecast collector: solar, wind and national load, as far ahead as NED goes.

Measured 2026-12-28: solar and onshore wind reach about 8 days, offshore wind and load
about 7. NED keeps one value per hour and overwrites it until delivery, so a forecast
as issued exists only if it was stored that day: this feed CANNOT be backfilled.

Separate from `NedCollector` (`ned_production`), whose window ends with the collection
day and whose shape Augur parses. Not built on the nednl client: that reads one page only,
and NED's default page of 144 rows would cut the horizon at 6 days without an error.

Data: {type: {timestamp: {capacity_kw, volume_kwh, last_update}}}, hourly. `last_update`
is when NED last wrote that hour: hours already past at collection are near-nowcasts.
Every series has the same fields: `MEMBER_MAPPED_FEEDS` (scripts/detect_schema_drift.py)
needs that to let a missing series warn instead of block the publish.
"""
import asyncio
from datetime import datetime, timedelta
from typing import Any, Dict, List, Optional

import aiohttp

from collectors._http_classifier import raise_if_permanent
from collectors.base import BaseCollector, RetryConfig, UpstreamNoDataError
from utils.timezone_helpers import normalize_timestamp_to_amsterdam

API_HOST = 'api.ned.nl'
API_URL = f'https://{API_HOST}/v1/utilizations'
PAGE_SIZE = 200  # NED's maximum; a larger number is silently cut to it
MAX_PAGES = 5
MIN_HOURS = 120  # 5 days; NED served 174-200 from local midnight
# With fewer, the feed counts as absent, which only warns. The drift gate blocks EVERY
# feed when under half of the previous day's series survive, or none do (4 -> 1, 2 -> 2 others).
MIN_SERIES = 3
TIMEOUT_SECONDS = 30

# type -> NED point, type and activity ids (1 = providing, 2 = consuming)
SERIES = {
    'solar':         {'point': 0, 'type': 2, 'activity': 1},
    'wind_onshore':  {'point': 0, 'type': 1, 'activity': 1},
    'wind_offshore': {'point': 14, 'type': 17, 'activity': 1},
    'load':          {'point': 0, 'type': 59, 'activity': 2},
}


def _amsterdam(timestamp: str) -> datetime:
    return normalize_timestamp_to_amsterdam(datetime.fromisoformat(timestamp.replace('Z', '+00:00')))


class NedForecastCollector(BaseCollector):
    """Hourly NED.nl forecasts over the full published horizon."""

    def __init__(self, api_key: str, retry_config: RetryConfig = None):
        super().__init__(
            name="NedForecastCollector",
            data_type="energy_forecast",
            source="NED.nl (Nationaal Energie Dashboard)",
            units="kW (capacity), kWh (volume)",
            # Each series retries on its own; repeating the whole set on top adds nothing.
            retry_config=retry_config or RetryConfig(max_attempts=1),
            host_breaker_key=API_HOST,
        )
        self.api_key = api_key
        self._delivered: List[str] = []
        self._last_fetch_error: Optional[Exception] = None

    async def _request(self, session: aiohttp.ClientSession, params: Dict[str, Any]) -> Dict[str, Any]:
        async with session.get(API_URL, params=params, allow_redirects=False) as response:
            response.raise_for_status()  # redirects are not followed: the key would go along
            return await response.json(content_type=None)

    async def _fetch_series(self, session, name: str, start_time: datetime, end_time: datetime) -> List[Dict]:
        """One series' records; [] after a failure, which is recorded as a quality issue."""
        params = {
            **SERIES[name],
            'granularity': 5,          # hourly
            'granularitytimezone': 1,  # CET
            'classification': 1,       # forecast
            'itemsPerPage': PAGE_SIZE,
            'order[validfrom]': 'asc',  # so pages do not overlap
            # Both bounds exclude their own day's midnight: ask a day wider, trim in _parse_response.
            'validfrom[strictly_after]': (start_time - timedelta(days=1)).strftime('%Y-%m-%d'),
            'validfrom[strictly_before]': (end_time + timedelta(days=1)).strftime('%Y-%m-%d'),
        }
        last_error: Exception = RuntimeError(f"{API_HOST} not asked: shared circuit breaker is open")

        async def attempt():
            nonlocal last_error
            try:
                records: List[Dict] = []
                for page in range(1, MAX_PAGES + 1):
                    payload = await self._request(session, {**params, 'page': page})
                    records += payload['hydra:member']
                    if len(records) >= payload['hydra:totalItems'] or not payload['hydra:member']:
                        break
                hours, total = len({r['validfrom'] for r in records}), payload['hydra:totalItems']
                if hours < total:
                    raise ValueError(f"got {hours} of {total} hours")
                return records
            except Exception as e:
                last_error = e
                raise_if_permanent(e, context=f"{self.name} {name}")
                raise

        records = await self._retry_single(attempt)
        if records is None:
            self._last_fetch_error = last_error
            self._record_swallowed_error(f"{name} forecast", last_error)
            return []
        if not records:
            self._record_swallowed_error(
                f"{name} forecast", UpstreamNoDataError("NED returned no records"))
        return records

    async def _fetch_raw_data(self, start_time: datetime, end_time: datetime, **kwargs) -> Dict[str, List[Dict]]:
        self._last_fetch_error = None
        timeout = aiohttp.ClientTimeout(total=TIMEOUT_SECONDS)
        headers = {'X-AUTH-TOKEN': self.api_key, 'Accept': 'application/ld+json'}
        async with aiohttp.ClientSession(timeout=timeout, headers=headers) as session:
            results = await asyncio.gather(
                *(self._fetch_series(session, name, start_time, end_time) for name in SERIES))
        return dict(zip(SERIES, results))

    @staticmethod
    def _parse_series(records: List[Dict], start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        rows = {}
        for record in records:
            if record.get('capacity') is None or record.get('volume') is None:
                continue
            delivery = _amsterdam(record['validfrom'])
            if start_time <= delivery < end_time:
                rows[delivery.isoformat()] = {  # not the datetime: both 02:00s in October compare equal
                    'capacity_kw': float(record['capacity']),
                    'volume_kwh': float(record['volume']),
                    'last_update': _amsterdam(record['lastupdate']).isoformat(),
                }
        return dict(sorted(rows.items(), key=lambda row: datetime.fromisoformat(row[0]).timestamp()))

    def _parse_response(self, raw_data, start_time: datetime, end_time: datetime) -> Dict[str, Dict[str, Any]]:
        parsed = {}
        for name, records in raw_data.items():
            if not records:
                continue  # already recorded by _fetch_series
            try:
                series = self._parse_series(records, start_time, end_time)
            except Exception as e:  # one malformed series must not cost the others
                self._record_swallowed_error(f"{name} forecast (unreadable)", e)
                continue
            if len(series) < MIN_HOURS:
                self._add_quality_issue(
                    'short_horizon', 'warning',
                    f"{name}: only {len(series)} forecast hours (expected >= {MIN_HOURS})",
                    {'series': name, 'hours': len(series)})
            if series:  # a missing series is left out, never published as {}
                parsed[name] = series
        if len(parsed) < MIN_SERIES:
            if self._last_fetch_error is not None:
                self.logger.error(f"only {len(parsed)} of {len(SERIES)} series delivered")
                raise self._last_fetch_error  # so the report shows its HTTP status
            raise ValueError(f"only {len(parsed)} of {len(SERIES)} NED forecast series delivered: {list(parsed)}")
        self._delivered = list(parsed)
        return parsed

    def _normalize_timestamps(self, data):
        return data  # done in _parse_response

    def _validate_data(self, data, start_time, end_time):
        missing = [name for name in SERIES if name not in data]
        return not missing, [f"{name}: no forecast delivered" for name in missing]

    def _get_metadata(self, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        metadata = super()._get_metadata(start_time, end_time)
        metadata.update({
            'energy_types': self._delivered,
            'granularity': 'hourly',
            'country': 'NL',
            'description': 'NED.nl forecasts as issued: solar, wind and national load, full horizon',
        })
        return metadata
