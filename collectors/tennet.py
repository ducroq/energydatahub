"""
TenneT System Imbalance Collector
----------------------------------
Collects Dutch grid system imbalance data from TenneT TSO using the official
tenneteu-py library and the new tennet.eu API.

Data includes:
- System imbalance volume (MW)
- Imbalance settlement price (EUR/MWh)
- Balance delta information

File: collectors/tennet.py
Created: 2025-11-15
Updated: 2025-11-15 (migrated to tennet.eu API)
Author: Energy Data Hub Project

API Documentation: https://developer.tennet.eu/
API Registration: https://www.tennet.eu/registration-api-token
"""

import asyncio
import copy
import json
import logging
import math
import os
import time
import uuid
from datetime import datetime, timedelta
from collections.abc import Mapping
from typing import Any, Dict, List, Optional

import pandas as pd
from tenneteu import TenneTeuClient

from collectors.base import (
    BaseCollector,
    CircuitBreakerConfig,
    CollectionMetrics,
    CollectorStatus,
    NonRetryableError,
    RetryConfig,
)
from collectors._http_classifier import (
    PERMANENT_HTTP_STATUSES as _PERMANENT_HTTP_STATUSES,
    describe_http_error,
    extract_http_status as _extract_http_status,
    raise_if_permanent,
)
from utils.data_types import EnhancedDataSet
from utils.timezone_helpers import normalize_timestamp_to_amsterdam

logger = logging.getLogger(__name__)

# Aliases preserved for backward compatibility — the actual implementations
# live in `collectors/_http_classifier.py` so they can be shared with the
# ENTSO-E / NED / GIE collectors next time one of them hits a 422 cascade.


class TennetCollector(BaseCollector):
    """
    Collector for TenneT system imbalance data using the official tennet.eu API.

    Uses the tenneteu-py library to access TenneT's settlement prices and
    balance delta data.

    Note: Requires API key from https://www.tennet.eu/registration-api-token
    """

    def __init__(
        self,
        api_key: str,
        retry_config: Optional[RetryConfig] = None,
        circuit_breaker_config: Optional[CircuitBreakerConfig] = None,
    ):
        """
        Initialize TenneT collector.

        Args:
            api_key: TenneT API key (register at tennet.eu)
            retry_config: Optional retry configuration
            circuit_breaker_config: Optional circuit breaker configuration
        """
        super().__init__(
            name="TennetCollector",
            data_type="grid_imbalance",
            source="TenneT TSO (tennet.eu API)",
            units="MW",
            retry_config=retry_config,
            circuit_breaker_config=circuit_breaker_config,
        )
        self.api_key = api_key
        self.client = TenneTeuClient(api_key=api_key)
        # Tracks whether `balance_delta` data came through cleanly this
        # run, or whether the parser synthesised 0.0 placeholders because
        # the endpoint failed. Surfaced via `metadata['balance_delta_status']`
        # so downstream consumers can distinguish "API said 0" from "we
        # had to make it up" (security audit H1). Reset at top of
        # `_fetch_raw_data` each run.
        self._last_balance_delta_status: str = 'unknown'
        # Per-endpoint detail of a swallowed permanent error (status + body).
        self._last_endpoint_errors: Dict[str, Dict[str, Any]] = {}
        # Last X-RateLimit-Remaining-Day TenneT reported (8 a day per key);
        # recorded in issue details so the reset behaviour gets measured.
        self._quota_remaining: Optional[str] = None
        session = getattr(self.client, 's', None)
        if session is not None and hasattr(session, 'hooks'):
            session.hooks.setdefault('response', []).append(self._note_quota)

    async def _fetch_raw_data(
        self, start_time: datetime, end_time: datetime, **kwargs
    ) -> Dict[str, pd.DataFrame]:
        """
        Fetch raw data from TenneT API using tenneteu-py library.

        Args:
            start_time: Start of data range (Amsterdam timezone)
            end_time: End of data range (Amsterdam timezone)
            **kwargs: Additional parameters

        Returns:
            Dict with DataFrames for settlement prices and balance delta

        Raises:
            Exception: If API request fails
        """
        self.logger.debug(
            f"Fetching TenneT data from {start_time.date()} to {end_time.date()}"
        )
        # Reset per-run synthesis flag so the metadata stamp reflects THIS
        # run, not the previous one. (Refactoring-guide H1's `collect()`
        # reset clears `_collector_quality_issues` separately.)
        self._last_balance_delta_status = 'unknown'
        self._last_endpoint_errors: Dict[str, Dict[str, Any]] = {}

        # settlement_prices is the primary signal — its failure aborts
        # the whole collection so the retry/bail-out machinery (issue
        # #25, classifier in 7673750) still applies.
        settlement_prices_df = await self._fetch_one_endpoint(
            self.client.query_settlement_prices,
            'settlement_prices',
            start_time,
            end_time,
            fatal_on_permanent=True,
        )

        # balance_delta is the secondary signal: fetched in chunks, never
        # raising, so it can neither take settlement_prices down nor send
        # the run into a retry that would spend the daily quota again.
        balance_delta_df, chunks_ok, chunks_total = await self._fetch_balance_delta_chunked(
            start_time, end_time
        )

        # When balance_delta is absent, emit a structured signal so a
        # downstream ML consumer (Augur) can distinguish "API said the
        # grid was balanced" from "we synthesised zero because the API
        # is dead" — without this, a synthetic flat-line is
        # indistinguishable from real balanced data (security audit H1).
        if balance_delta_df is not None and not balance_delta_df.empty and chunks_ok < chunks_total:
            self._last_balance_delta_status = 'partial'
            self._add_quality_issue(
                check_name='balance_delta_partial',
                severity='warning',
                message=(
                    f"TenneT balance_delta: {chunks_ok} of {chunks_total} request "
                    "windows arrived; the rest of the day defaulted to 0.0 / "
                    "direction='unknown'. Treat those as MISSING."
                ),
                details={'chunks_ok': chunks_ok, 'chunks_total': chunks_total,
                         'reason': self._balance_failure_reason(),
                         **self._last_endpoint_errors.get('balance_delta', {})},
            )
        elif balance_delta_df is None or balance_delta_df.empty:
            self._last_balance_delta_status = 'synthesised'
            self._add_quality_issue(
                check_name='balance_delta_synthesised',
                severity='warning',
                message=(
                    "TenneT balance_delta endpoint returned no data — "
                    "balance_delta values defaulted to 0.0 and "
                    "direction='unknown' across the published day. "
                    "Treat as MISSING, not as a balanced grid."
                ),
                details={
                    'reason': self._balance_failure_reason(),
                    # HTTP status + scrubbed body: for 165 runs this said
                    # only "error" while the body named the cause.
                    **self._last_endpoint_errors.get('balance_delta', {}),
                },
            )
        else:
            self._last_balance_delta_status = 'complete'

        record_count_settlement = len(settlement_prices_df) if settlement_prices_df is not None else 0
        record_count_balance = len(balance_delta_df) if balance_delta_df is not None else 0
        self.logger.info(
            f"Fetched TenneT data: {record_count_settlement} settlement price records, "
            f"{record_count_balance} balance delta records"
        )

        return {
            'settlement_prices': settlement_prices_df,
            'balance_delta': balance_delta_df
        }

    # TenneT's balance-delta-high-res refuses a window over ~4-6h with HTTP
    # 422 "Period out of bounds" (4h accepted, 6h refused, measured
    # 2026-12-12). The key allows 8 calls a day, shared with every machine
    # using it: one settlement call + 6 four-hour windows = 7 for a day.
    BALANCE_DELTA_CHUNK = timedelta(hours=4)
    # The 12-13 run: settlement + 2 windows passed within a second, the 3rd
    # window got a 429 67 ms later, and the last Remaining-Day seen was 6.
    # Hypothesis (not settled: 8 - 3 = 5, so that 6 may lag): a burst limit,
    # not the day quota. TenneT's portal says limits are enforced exactly
    # from Monday 7 December (2026) and publishes no figure. A 429 whose OWN
    # headers say day quota is left (Remaining-Day > 0, or else a Retry-After
    # up to BALANCE_BURST_MAX_WAIT_S) gets one retry per run after
    # max(BALANCE_BURST_RETRY_S, Retry-After); the windows after it are
    # spaced by that wait. Balance delta then costs at most 6 windows + 1
    # (7 + 1 on the 25-hour October DST day), on top of settlement's own
    # base-class retries (kept, ruled 2026-12-12). Any other 429 stops at once.
    BALANCE_BURST_RETRY_S = 30.0
    BALANCE_BURST_MAX_WAIT_S = 120.0
    BALANCE_COVERAGE_MIN = 0.95  # share of price intervals that must get a balance value

    async def _fetch_balance_delta_chunked(
        self, start_time: datetime, end_time: datetime
    ) -> tuple:
        """Fetch balance delta in BALANCE_DELTA_CHUNK windows, as 15-min means.

        Returns (DataFrame or None, chunks_ok, chunks_total). Never raises.
        Stops at the first failed window: after a 422 or a day-quota 429
        every further call would fail too and only burn the shared daily
        quota. The one exception is a burst-limit 429 (_burst_wait): one
        retry per run, then paced windows. The failure's status, scrubbed
        body and the 429's own rate-limit headers go to _last_endpoint_errors.
        """
        # Windows in UTC: wall-clock arithmetic makes the October DST day's
        # first window 5h, past the measured 4h limit.
        tz = 'Europe/Amsterdam'
        cursor, stop = pd.Timestamp(start_time).tz_convert('UTC'), pd.Timestamp(end_time).tz_convert('UTC')
        windows = []
        while cursor < stop:
            windows.append((cursor, min(cursor + self.BALANCE_DELTA_CHUNK, stop)))
            cursor = windows[-1][1]
        loop = asyncio.get_event_loop()
        frames, ok = [], 0
        retries, pace = 0, 0.0
        for w_start, w_end in windows:
            w_start, w_end = w_start.tz_convert(tz), w_end.tz_convert(tz)
            try:
                if pace:
                    await asyncio.sleep(pace)
                try:
                    raw = await loop.run_in_executor(
                        None, self.client.query_balance_delta, w_start, w_end)
                except Exception as e:
                    wait = self._burst_wait(e)
                    if wait is None or retries:
                        raise
                    retries, pace = 1, wait
                    self.logger.info(
                        f"TenneT balance_delta window {w_start}: burst-limit 429 "
                        f"({self._rate_limit_headers(e)}); retrying once in {wait:.0f}s, "
                        "then spacing the remaining windows")
                    await asyncio.sleep(wait)
                    raw = await loop.run_in_executor(
                        None, self.client.query_balance_delta, w_start, w_end)
                frame = self._to_quarter_hours(raw, w_start, w_end)
            except Exception as e:
                detail = describe_http_error(e)
                own = self._rate_limit_headers(e)
                self._last_endpoint_errors['balance_delta'] = {
                    **detail, 'window': f"{w_start.isoformat()}/{w_end.isoformat()}",
                    'covered_until': windows[ok - 1][1].tz_convert(tz).isoformat() if ok else None,
                    # From the failed response itself; None if it carried none.
                    'quota_remaining_day': own.get('X-RateLimit-Remaining-Day'),
                    # Last value any earlier response reported (may be stale).
                    'quota_last_seen': self._quota_remaining,
                    'rate_limit_headers': own,
                    'burst_retries': retries}
                self.logger.warning(
                    f"TenneT balance_delta window {w_start}..{w_end} failed "
                    f"(HTTP {detail.get('http_status')}): "
                    f"{detail.get('response_excerpt', detail['error_type'])}; "
                    f"stopping after {ok} of {len(windows)} windows"
                )
                break
            ok += 1
            if not frame.empty:
                frames.append(frame)
        if not frames:
            return None, ok, len(windows)
        df = pd.concat(frames)
        df = df[~df.index.duplicated(keep='first')].sort_index()
        return df, ok, len(windows)

    @staticmethod
    def _to_quarter_hours(df: pd.DataFrame, w_start=None, w_end=None) -> pd.DataFrame:
        """12-second balance rows -> mean per 15-min interval (Amsterdam).

        tenneteu-py indexes rows at date + (Isp - 1) * 12 s. Rows at or after
        w_end are dropped: an inclusive date_to would otherwise put one stray
        sample into the next window's first quarter. (Rows indexed BEFORE
        their window, as a per-request Isp would give, are caught by the
        coverage check in _parse_response.) Flooring is done in UTC: a local
        floor raises on the October DST hour.
        """
        if df is None or df.empty:
            return pd.DataFrame()
        idx = pd.DatetimeIndex(df.index)
        if idx.tz is None:
            idx = idx.tz_localize('Europe/Amsterdam', ambiguous='NaT', nonexistent='NaT')
        numeric = df.apply(pd.to_numeric, errors='coerce')
        numeric.index = idx
        numeric = numeric[numeric.index.notna()]
        if w_end is not None:
            numeric = numeric[numeric.index < w_end]
        if numeric.empty:
            return pd.DataFrame()
        numeric.index = numeric.index.tz_convert('UTC').floor('15min').tz_convert('Europe/Amsterdam')
        out = numeric.groupby(level=0).mean()
        out.index.name = 'timestamp'
        return out

    def _note_quota(self, response, *args, **kwargs):
        remaining = getattr(response, 'headers', {}).get('X-RateLimit-Remaining-Day')
        if remaining is not None:
            self._quota_remaining = remaining
        return response

    @staticmethod
    def _rate_limit_headers(exc: BaseException) -> Dict[str, str]:
        """X-RateLimit-* and Retry-After headers of the exception's OWN response."""
        headers = getattr(getattr(exc, 'response', None), 'headers', None)
        if not isinstance(headers, Mapping):
            return {}
        out = {}
        for k, v in headers.items():
            if str(k).lower().startswith(('x-ratelimit', 'retry-after')):
                # Canonical casing for the two keys the code reads.
                key = {'x-ratelimit-remaining-day': 'X-RateLimit-Remaining-Day',
                       'retry-after': 'Retry-After'}.get(str(k).lower(), str(k))
                out[key] = str(v)
        return out

    def _burst_wait(self, exc: BaseException) -> Optional[float]:
        """Seconds to wait before retrying a burst-limit 429, else None.

        Judged on the 429's own headers only, never on an earlier response's:
        Remaining-Day > 0 is a burst limit, <= 0 the day quota. Without it, a
        Retry-After up to BALANCE_BURST_MAX_WAIT_S counts as a burst limit.
        Neither header: unknown, so no retry.
        """
        if describe_http_error(exc).get('http_status') != 429:
            return None
        own = self._rate_limit_headers(exc)
        try:
            retry_after = float(own['Retry-After'])
        except (KeyError, ValueError):
            retry_after = None
        try:
            if int(own['X-RateLimit-Remaining-Day']) <= 0:
                return None
        except (KeyError, ValueError):
            if retry_after is None:
                return None
        wait = max(self.BALANCE_BURST_RETRY_S, retry_after or 0.0)
        return wait if wait <= self.BALANCE_BURST_MAX_WAIT_S else None

    def _balance_failure_reason(self) -> str:
        err = self._last_endpoint_errors.get('balance_delta')
        if not err:
            return 'empty response'
        status = err.get('http_status')
        if status == 429:
            try:
                day_left = int(err.get('quota_remaining_day')) > 0
            except (TypeError, ValueError):
                return 'rate limited (which limit unknown)'
            return ('rate limited (burst limit; day quota not spent)' if day_left
                    else 'rate limited (daily quota exhausted)')
        if status in _PERMANENT_HTTP_STATUSES:
            return 'endpoint permanent error'
        return f"HTTP {status}" if status else err.get('error_type', 'error')

    async def _fetch_one_endpoint(
        self,
        call,
        name: str,
        start_time: datetime,
        end_time: datetime,
        fatal_on_permanent: bool,
    ) -> Optional[pd.DataFrame]:
        """
        Run one TenneT API call in the executor with HTTP-status
        classification (refactoring-guide M1: collapse the two near-
        identical endpoint fetch+classify blocks).

        Args:
            call: The synchronous client method to invoke
                (e.g. `self.client.query_settlement_prices`).
            name: Endpoint identifier for logs ('settlement_prices' /
                'balance_delta'). Surfaced in the NonRetryableError
                context so a 4am operator can pin which endpoint died.
            start_time, end_time: Forwarded to the client method.
            fatal_on_permanent: True for the primary signal (raise
                NonRetryableError on 4xx → BaseCollector bails out).
                False for secondary signals (swallow permanent errors,
                return None so the caller can record the degradation).

        Returns:
            The DataFrame on success; None when fatal_on_permanent=False
            and the endpoint returned a permanent error.

        Raises:
            NonRetryableError: fatal_on_permanent + permanent status.
            Exception: transient error path — propagated so
                BaseCollector's retry loop can take another attempt.
        """
        loop = asyncio.get_event_loop()
        try:
            return await loop.run_in_executor(None, call, start_time, end_time)
        except Exception as e:
            status = _extract_http_status(e)
            suffix = f" (HTTP {status})" if status else ""

            if fatal_on_permanent:
                self.logger.error(f"Failed to fetch TenneT {name}: {e}{suffix}")
                raise_if_permanent(e, context=f"TenneT {name}")
                raise

            if status in _PERMANENT_HTTP_STATUSES:
                detail = describe_http_error(e)
                self._last_endpoint_errors[name] = detail
                self.logger.warning(
                    f"TenneT {name} returned HTTP {status} (permanent): "
                    f"{detail.get('response_excerpt', '')} — "
                    "continuing without it; secondary signal degraded"
                )
                return None

            # Transient (5xx, 429, timeout) on a non-fatal endpoint — log
            # WARNING (not ERROR; the retry loop will have another go,
            # opus L1 finding) and propagate.
            self.logger.warning(
                f"TenneT {name} transient fetch error: {e}{suffix} — propagating for retry"
            )
            raise

    def _parse_response(
        self, raw_data: Dict[str, pd.DataFrame], start_time: datetime, end_time: datetime
    ) -> Dict[str, Dict[str, Any]]:
        """
        Parse TenneT API response DataFrames into normalized dict.

        Args:
            raw_data: Dict containing 'settlement_prices' and 'balance_delta' DataFrames
            start_time: Start of data range
            end_time: End of data range

        Returns:
            Dict with timestamps as keys, imbalance data as values
            {
                '2025-11-15T00:00:00+01:00': {
                    'imbalance_price': 48.50,
                    'balance_delta': -45.2,
                    'direction': 'long'
                },
                ...
            }

        Raises:
            ValueError: If data parsing fails
        """
        settlement_prices_df = raw_data.get('settlement_prices')
        balance_delta_df = raw_data.get('balance_delta')

        if settlement_prices_df is None or settlement_prices_df.empty:
            raise ValueError("No settlement prices data received from TenneT API")

        parsed_data = {}

        # Parse settlement prices (imbalance prices per balancing time unit)
        # The timestamp is in the DataFrame index, not in a column
        for timestamp, row in settlement_prices_df.iterrows():
            try:
                # Timestamp is the index
                if isinstance(timestamp, pd.Timestamp):
                    timestamp_str = timestamp.isoformat()
                elif isinstance(timestamp, datetime):
                    timestamp_str = timestamp.isoformat()
                else:
                    timestamp_str = str(timestamp)

                # Get imbalance price from shortage/surplus prices
                # Use Mid Price if available, otherwise average of shortage and surplus
                imbalance_price = None

                # Try 'Mid Price' first
                if 'Mid Price' in row.index and pd.notna(row['Mid Price']):
                    imbalance_price = float(row['Mid Price'])
                # Otherwise try Price Shortage/Surplus
                elif 'Price Shortage' in row.index and 'Price Surplus' in row.index:
                    shortage = row['Price Shortage']
                    surplus = row['Price Surplus']
                    if pd.notna(shortage) and pd.notna(surplus):
                        imbalance_price = (float(shortage) + float(surplus)) / 2
                    elif pd.notna(shortage):
                        imbalance_price = float(shortage)
                    elif pd.notna(surplus):
                        imbalance_price = float(surplus)

                # Try dispatch prices as fallback
                if imbalance_price is None:
                    if 'Price Dispatch Up' in row.index and pd.notna(row['Price Dispatch Up']):
                        imbalance_price = float(row['Price Dispatch Up'])
                    elif 'Price Dispatch Down' in row.index and pd.notna(row['Price Dispatch Down']):
                        imbalance_price = float(row['Price Dispatch Down'])

                if imbalance_price is None:
                    self.logger.debug(f"No price data available for {timestamp_str}")
                    continue

                # Initialize data entry
                if timestamp_str not in parsed_data:
                    parsed_data[timestamp_str] = {
                        'imbalance_price': imbalance_price,
                        'balance_delta': 0.0,
                        'direction': 'unknown'
                    }
                else:
                    parsed_data[timestamp_str]['imbalance_price'] = imbalance_price

            except (KeyError, ValueError, TypeError) as e:
                self.logger.warning(f"Failed to parse settlement price row: {e}")
                continue

        # Parse balance delta if available
        if balance_delta_df is not None and not balance_delta_df.empty:
            matched = set()
            for timestamp, row in balance_delta_df.iterrows():
                try:
                    # Timestamp is the index
                    if isinstance(timestamp, pd.Timestamp):
                        timestamp_str = timestamp.isoformat()
                    elif isinstance(timestamp, datetime):
                        timestamp_str = timestamp.isoformat()
                    else:
                        timestamp_str = str(timestamp)

                    # Calculate net balance delta from IGCC (International Grid Control Cooperation)
                    # Power In IGCC = import (positive), Power Out IGCC = export (negative)
                    balance_delta = None

                    if 'Power In Igcc' in row.index and 'Power Out Igcc' in row.index:
                        power_in = row['Power In Igcc']
                        power_out = row['Power Out Igcc']
                        if pd.notna(power_in) and pd.notna(power_out):
                            # Net balance: positive = importing/short, negative = exporting/long
                            balance_delta = float(power_in) - float(power_out)

                    # Also consider activated aFRR (automatic Frequency Restoration Reserve)
                    if 'Power In Activated Afrr' in row.index and 'Power Out Activated Afrr' in row.index:
                        afrr_in = row['Power In Activated Afrr']
                        afrr_out = row['Power Out Activated Afrr']
                        if pd.notna(afrr_in) and pd.notna(afrr_out):
                            if balance_delta is None:
                                balance_delta = 0.0
                            balance_delta += float(afrr_in) - float(afrr_out)

                    if balance_delta is None:
                        continue

                    # Calculate direction from balance delta
                    # Negative = net export/oversupply (long), Positive = net import/undersupply (short)
                    direction = 'long' if balance_delta < 0 else 'short' if balance_delta > 0 else 'balanced'

                    # Update or create data entry
                    # Only where a settlement price exists: inventing
                    # imbalance_price=0.0 here published a fake price.
                    if timestamp_str in parsed_data:
                        parsed_data[timestamp_str]['balance_delta'] = balance_delta
                        parsed_data[timestamp_str]['direction'] = direction
                        matched.add(timestamp_str)

                except (KeyError, ValueError, TypeError) as e:
                    self.logger.warning(f"Failed to parse balance delta row: {e}")
                    continue

            # Denominator: how many price rows actually got a balance value.
            # Catches what no other check sees: windows indexed onto the wrong
            # hours (dedup keeps the first, the rest stay 0.0 'unknown'), or a
            # timestamp format that no longer matches the prices'.
            total = len(parsed_data)
            if total and len(matched) < self.BALANCE_COVERAGE_MIN * total \
                    and self._last_balance_delta_status == 'complete':
                self._last_balance_delta_status = 'partial'
                self._add_quality_issue(
                    check_name='balance_delta_coverage',
                    severity='warning',
                    message=(f"TenneT balance_delta matched {len(matched)} of {total} "
                             "price intervals; the rest defaulted to 0.0 / 'unknown'."),
                    details={'matched': len(matched), 'total': total},
                )

        self.logger.info(f"Parsed {len(parsed_data)} TenneT data points")

        if not parsed_data:
            raise ValueError("No valid data points parsed from TenneT API")

        return parsed_data

    def _normalize_timestamps(
        self, data: Dict[str, Dict[str, Any]]
    ) -> Dict[str, Dict[str, Any]]:
        """
        Normalize all timestamps to Amsterdam timezone.

        Overrides base class to handle complex data structure.

        Args:
            data: Dict with timestamp strings as keys, dicts as values

        Returns:
            Dict with normalized timestamp strings
        """
        normalized = {}

        for timestamp_str, values in data.items():
            try:
                # Parse the timestamp
                dt = datetime.fromisoformat(timestamp_str.replace("Z", "+00:00"))

                # Normalize to Amsterdam
                normalized_dt = normalize_timestamp_to_amsterdam(dt)

                # Use ISO format as key
                normalized[normalized_dt.isoformat()] = values

            except Exception as e:
                self.logger.warning(
                    f"Failed to normalize timestamp '{timestamp_str}': {e}. Keeping original."
                )
                normalized[timestamp_str] = values

        return normalized

    def _create_dataset(
        self,
        parsed_data: Dict[str, Dict[str, Any]],
        start_time: datetime,
        end_time: datetime,
    ) -> EnhancedDataSet:
        """
        Create EnhancedDataSet from parsed TenneT data.

        Converts complex per-timestamp data into separate time series
        for imbalance price, balance delta, and direction.

        Args:
            parsed_data: Dict of timestamp -> imbalance data
            start_time: Start of data range
            end_time: End of data range

        Returns:
            EnhancedDataSet with metadata and data
        """
        # Base metadata from `_get_metadata` so all collector-specific
        # fields (country_code, market, resolution, data_fields,
        # api_version, balance_delta_status) land in the published
        # envelope. Previously this method built its own metadata dict
        # from scratch, which meant any new field added to _get_metadata
        # (e.g. balance_delta_status, 4c59378) was silently dropped at
        # the publish boundary — the unit tests for _get_metadata
        # passed but the actual file never got the stamp. Discovered in
        # the 2026-06-08 18:46 dispatched verification run.
        metadata = self._get_metadata(start_time, end_time)
        # Per-run augments (not in _get_metadata because they depend on
        # the parsed payload size and current wall-clock).
        metadata["data_points"] = len(parsed_data)
        metadata["collection_timestamp"] = datetime.now().isoformat()
        # Preserve the long-standing 'country' alias for backward
        # compatibility with downstream consumers; 'country_code' from
        # _get_metadata is the canonical field going forward.
        metadata["country"] = "NL"

        # Convert to simplified format for chart display
        # Separate imbalance price from balance delta
        imbalance_price_data = {ts: data["imbalance_price"] for ts, data in parsed_data.items()}
        balance_delta_data = {ts: data["balance_delta"] for ts, data in parsed_data.items()}
        direction_data = {ts: data["direction"] for ts, data in parsed_data.items()}

        dataset = EnhancedDataSet(
            metadata=metadata,
            data={
                "imbalance_price": imbalance_price_data,
                "balance_delta": balance_delta_data,
                "direction": direction_data,
            },
        )

        return dataset

    # One complete day, kept between runs in the file this variable names
    # (set by scripts/run_collection.sh; unset = off). A held slot is collected
    # again every hour, and each try needs 6-7 of the 8 daily balance-delta calls: on
    # 2026-12-19 that published zeros after two runs had fetched the full day.
    DAY_CACHE_ENV = 'EDH_TENNET_CACHE'

    @staticmethod
    def _window_key(start_time: datetime, end_time: datetime) -> str:
        return f"{start_time.isoformat()}/{end_time.isoformat()}"

    @staticmethod
    def _is_full_day(data: Any, start_time: datetime, end_time: datetime) -> bool:
        """Every 15-min interval has a price and a real balance value."""
        if not isinstance(data, dict):
            return False
        # Via UTC: same-zone subtraction is wall-clock, an hour off on DST days.
        expected = pd.date_range(
            pd.Timestamp(start_time).tz_convert('UTC'),
            pd.Timestamp(end_time).tz_convert('UTC'),
            freq='15min', inclusive='left').tz_convert('Europe/Amsterdam')
        return set(data) == {ts.isoformat() for ts in expected} and all(
            isinstance(v, dict)
            and all(type(v.get(k)) in (int, float) and math.isfinite(v[k])
                    for k in ('imbalance_price', 'balance_delta'))
            and v.get('direction') in ('long', 'short', 'balanced')
            for v in data.values())

    def _load_complete_day(
        self, start_time: datetime, end_time: datetime
    ) -> Optional[Dict[str, Any]]:
        """The saved day for exactly this window, else None. Never raises."""
        path = os.environ.get(self.DAY_CACHE_ENV)
        if not path or not os.path.exists(path):
            return None
        try:
            with open(path) as fh:
                saved = json.load(fh)
            if saved['window'] != self._window_key(start_time, end_time):
                return None
            datetime.fromisoformat(saved['collected_at'])
            if self._is_full_day(saved['data'], start_time, end_time):
                return saved
            self.logger.warning("Saved TenneT day is incomplete; fetching again")
        except Exception as e:
            self.logger.warning(
                f"Saved TenneT day is unreadable ({type(e).__name__}); fetching again")
        return None

    def _save_complete_day(
        self, data: Dict[str, Dict[str, Any]], start_time: datetime,
        end_time: datetime, collected_at: str
    ) -> None:
        """Save a complete day only, so a partial one is always retried. Never raises."""
        path = os.environ.get(self.DAY_CACHE_ENV)
        if not path or self._last_balance_delta_status != 'complete' \
                or self._collector_quality_issues:
            return
        try:
            if not self._is_full_day(data, start_time, end_time):
                self.logger.warning(
                    "TenneT day has gaps, so it is not kept; a retry will fetch it again")
                return
            tmp = f"{path}.tmp"
            with open(tmp, 'w') as fh:
                json.dump({'window': self._window_key(start_time, end_time),
                           'collected_at': collected_at, 'data': data}, fh)
            os.replace(tmp, path)
        except Exception as e:
            self.logger.warning(f"Could not save the TenneT day: {type(e).__name__}")

    async def collect(
        self, start_time: datetime, end_time: datetime, **kwargs
    ) -> Optional[EnhancedDataSet]:
        """
        Main collection workflow for TenneT data.

        Overrides base class to handle complex data structure with
        multiple fields per timestamp.

        Args:
            start_time: Start of time range
            end_time: End of time range
            **kwargs: Additional parameters

        Returns:
            EnhancedDataSet with collected data, or None if failed
        """
        collection_id = str(uuid.uuid4())[:8]
        start_timestamp = time.time()

        # Reset per-run quality signals at the top of every collect() —
        # mirrors BaseCollector's behaviour so this custom collect()
        # override honours the same contract. Without this, stale
        # `balance_delta_synthesised` warnings from a prior run could
        # leak into a healthy run (refactoring H1 fix, 4c59378).
        self._reset_quality_issues()

        # Check circuit breaker
        if not self._check_circuit_breaker():
            self.logger.warning(
                f"[{collection_id}] Collection skipped - circuit breaker OPEN"
            )
            self._note_failure(None)
            return None

        self.logger.info(
            f"[{collection_id}] Starting collection: {start_time} to {end_time}"
        )

        metrics = CollectionMetrics(
            collection_id=collection_id,
            collector_name=self.name,
            start_time=start_time,
            end_time=end_time,
            duration_seconds=0.0,
            status=CollectorStatus.FAILED,
            attempt_count=0,
            data_points_collected=0,
        )

        try:
            saved = self._load_complete_day(start_time, end_time)
            if saved:
                normalized_data = saved['data']
                self._last_balance_delta_status = 'complete'
                self.logger.info(
                    f"[{collection_id}] Reusing the complete TenneT day collected at "
                    f"{saved['collected_at']}; no API calls"
                )
            else:
                # Step 1: Fetch raw data with retry
                self.logger.debug(f"[{collection_id}] Fetching raw data...")
                raw_data = await self._retry_with_backoff(
                    self._fetch_raw_data, start_time, end_time, **kwargs
                )
                metrics.attempt_count = self.retry_config.max_attempts

                # Step 2: Parse response
                self.logger.debug(f"[{collection_id}] Parsing response...")
                parsed_data = self._parse_response(raw_data, start_time, end_time)

                # Step 3: Normalize timestamps
                self.logger.debug(f"[{collection_id}] Normalizing timestamps...")
                normalized_data = self._normalize_timestamps(parsed_data)

            # Step 4: Create EnhancedDataSet with complex structure
            self.logger.debug(f"[{collection_id}] Creating dataset...")
            dataset = self._create_dataset(normalized_data, start_time, end_time)
            if saved:
                dataset.metadata['collection_timestamp'] = saved['collected_at']
            else:
                self._save_complete_day(
                    normalized_data, start_time, end_time,
                    dataset.metadata['collection_timestamp'])

            # Auto-inject `collector_quality_issues` into the dataset's
            # metadata — mirrors BaseCollector.collect()'s contract so
            # this override honours the hook. Without this, the
            # `balance_delta_synthesised` warning emitted by
            # _fetch_raw_data would never reach the published file
            # (the unit-test-level _add_quality_issue passed, the live
            # file never got the signal — silent-quality-gate-skip
            # pattern from memory/MEMORY.md Active Decisions).
            if self._collector_quality_issues:
                dataset.metadata['collector_quality_issues'] = copy.deepcopy(
                    self._collector_quality_issues
                )

            # Update metrics
            metrics.data_points_collected = len(normalized_data)
            metrics.status = CollectorStatus.SUCCESS
            metrics.duration_seconds = time.time() - start_timestamp

            self.logger.info(
                f"[{collection_id}] Collection complete: "
                f"{metrics.data_points_collected} data points in "
                f"{metrics.duration_seconds:.2f}s "
                f"(status: {metrics.status.value})"
            )

            # Record success for circuit breaker
            self._record_success()

            self._metrics_history.append(metrics)
            return dataset

        except Exception as e:
            # Collection failed
            metrics.duration_seconds = time.time() - start_timestamp
            metrics.status = CollectorStatus.FAILED
            metrics.errors.append(f"{type(e).__name__}: {e}")

            self.logger.error(
                f"[{collection_id}] Collection failed after "
                f"{metrics.duration_seconds:.2f}s: {e}"
            )

            self._note_failure(e)  # last_error, as BaseCollector.collect() does

            # Record failure for circuit breaker
            self._record_failure()

            self._metrics_history.append(metrics)
            return None

    def _get_metadata(self, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        """
        Get metadata for TenneT dataset.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Metadata dictionary
        """
        # Get base metadata from parent class
        metadata = super()._get_metadata(start_time, end_time)

        # Add TenneT-specific metadata
        metadata.update(
            {
                "country_code": "NL",
                "market": "transmission",
                "resolution": "PTU (15 minutes)",
                "data_fields": ["imbalance_price", "balance_delta", "direction"],
                "api_version": "tennet.eu v1",
                # Marker so a downstream consumer (Augur) can distinguish
                # an API-confirmed balanced grid from a synthesised
                # flat-line (security audit H1). Values:
                #   'complete'    — balance_delta fetched OK
                #   'synthesised' — endpoint permanent-failed; values
                #                   are 0.0 / direction='unknown' across
                #                   the day. Treat as MISSING, not as
                #                   real "balanced" signal.
                #   'partial'     — some request windows failed, or fewer
                #                   than BALANCE_COVERAGE_MIN of the price
                #                   intervals got a value (2026-12-12);
                #                   the uncovered ones are 0.0 / 'unknown'.
                #   'unknown'     — pre-fetch state (should not appear
                #                   in published metadata).
                "balance_delta_status": self._last_balance_delta_status,
            }
        )

        return metadata


# Example usage
async def main():
    """Example usage of TennetCollector."""
    from datetime import timedelta
    from zoneinfo import ZoneInfo
    import platform
    import os

    # Set Windows event loop policy if needed
    if platform.system() == "Windows":
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())

    # Get API key from environment or config
    api_key = os.getenv("TENNET_API_KEY", "your_api_key_here")

    if api_key == "your_api_key_here":
        print("Please set TENNET_API_KEY environment variable")
        print("Register at: https://www.tennet.eu/registration-api-token")
        return

    # Setup time range
    amsterdam_tz = ZoneInfo("Europe/Amsterdam")
    start = datetime.now(amsterdam_tz).replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)

    # Create collector and fetch data
    collector = TennetCollector(
        api_key=api_key,
        retry_config=RetryConfig(max_attempts=3),
        circuit_breaker_config=CircuitBreakerConfig(failure_threshold=3),
    )
    dataset = await collector.collect(start, end)

    if dataset:
        print(f"Collected {dataset.metadata['data_points']} data points")
        print(f"\nFirst 5 values:")
        for timestamp, price in list(dataset.data["imbalance_price"].items())[:5]:
            balance = dataset.data["balance_delta"][timestamp]
            direction = dataset.data["direction"][timestamp]
            print(f"  {timestamp}: €{price}/MWh, {balance} MW ({direction})")

        # Check metrics
        metrics = collector.get_metrics(limit=1)
        print(f"\nCollection metrics:")
        print(f"  Duration: {metrics[0].duration_seconds:.2f}s")
        print(f"  Status: {metrics[0].status.value}")
    else:
        print("Collection failed")


if __name__ == "__main__":
    asyncio.run(main())
