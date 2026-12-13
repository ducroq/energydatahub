"""
ENTSO-E Transparency Platform Collector
----------------------------------------
Collects day-ahead energy prices from ENTSO-E Transparency Platform using the
new base collector architecture.

File: collectors/entsoe.py
Created: 2025-10-25
Author: Energy Data Hub Project

Description:
    Implements BaseCollector for ENTSO-E data. Handles day-ahead price data
    from the European Network of Transmission System Operators for Electricity.

Usage:
    from collectors.entsoe import EntsoeCollector
    from datetime import datetime
    from zoneinfo import ZoneInfo

    collector = EntsoeCollector(api_key="your_api_key")
    amsterdam_tz = ZoneInfo('Europe/Amsterdam')
    start = datetime.now(amsterdam_tz)
    end = start + timedelta(days=1)

    data = await collector.collect(start, end, country_code='NL')
"""

import asyncio
from datetime import datetime
from typing import Any, Dict
import pandas as pd
from entsoe import EntsoePandasClient
from entsoe.exceptions import NoMatchingDataError
from functools import partial

from collectors.base import (
    BaseCollector, RetryConfig, CircuitBreakerConfig, UpstreamNoDataError
)
from collectors._entsoe_shared import ENTSOE_API_HOST
from collectors._host_breaker import HostBreakerOpenError, get_host_breaker
from utils.timezone_helpers import normalize_timestamp_to_amsterdam


class EntsoeCollector(BaseCollector):
    """
    Collector for ENTSO-E Transparency Platform day-ahead energy prices.

    Fetches prices from European electricity markets.
    """

    def __init__(self, api_key: str, retry_config: RetryConfig = None, circuit_breaker_config: CircuitBreakerConfig = None):
        """
        Initialize ENTSO-E collector.

        Args:
            api_key: ENTSO-E API key
            retry_config: Optional retry configuration
            circuit_breaker_config: Optional circuit breaker configuration
        """
        super().__init__(
            name="EntsoeCollector",
            data_type="energy_price",
            source="ENTSO-E Transparency Platform API v1.3",
            units="EUR/MWh",
            retry_config=retry_config,
            circuit_breaker_config=circuit_breaker_config,
            host_breaker_key=ENTSOE_API_HOST,
        )
        self.api_key = api_key

    async def _fetch_raw_data(
        self,
        start_time: datetime,
        end_time: datetime,
        country_code: str = 'NL',
        **kwargs
    ) -> pd.Series:
        """
        Fetch raw data from ENTSO-E Transparency Platform API.

        Args:
            start_time: Start of time range
            end_time: End of time range
            country_code: Country code (default: 'NL')

        Returns:
            Pandas Series with timestamp index and price values

        Raises:
            Exception: If API call fails
        """
        self.logger.debug(f"Fetching ENTSO-E data for {country_code}")
        # Metadata reports the zone actually fetched (entsoe_de was labelled NL, augur#51).
        self._country_code = country_code

        # Convert to pandas Timestamp and UTC for API
        start_timestamp = pd.Timestamp(start_time).tz_convert('UTC')
        end_timestamp = pd.Timestamp(end_time).tz_convert('UTC')

        self.logger.debug(
            f"Querying ENTSO-E API: {start_timestamp} to {end_timestamp} (UTC)"
        )

        # Create client
        client = EntsoePandasClient(api_key=self.api_key)

        # ENTSO-E API is synchronous, so we run in executor
        loop = asyncio.get_running_loop()
        query_func = partial(
            client.query_day_ahead_prices,
            country_code=country_code,
            start=start_timestamp,
            end=end_timestamp
        )

        # Execute in thread pool to not block event loop.
        # entsoe-py raises NoMatchingDataError when the Transparency Platform
        # responds successfully but has no day-ahead prices for the window
        # (a real upstream gap — happens when ENTSO-E hasn't published yet or
        # is having a publication incident). That is NOT a collector/API
        # failure, so translate it into UpstreamNoDataError: fast-fail (no
        # retry-burn), and let the orchestrator keep publishing healthy feeds
        # + fall back to the other day-ahead price sources (EnergyZero/EPEX/
        # Elspot). Root-caused during the 2026-06-30 NL+DE day-ahead outage (#38).
        #
        # This collector makes exactly ONE request per fetch, so it cannot use
        # `_retry_single`'s per-sub-request breaker hook (and must not: that
        # helper returns None on failure, which would swallow the
        # UpstreamNoDataError below that #38's critical-downgrade depends on).
        # The shared host breaker (#52) is therefore consulted inline. Without
        # this the two price collectors — the only members of CRITICAL_DATASETS
        # and the only ones the orchestrator gives retry rounds — would keep
        # hammering a dead host while their siblings were suppressed, and their
        # successes would never close the breaker for those siblings.
        breaker = (
            get_host_breaker(self.host_breaker_key)
            if self.host_breaker_key else None
        )
        if breaker is not None and not breaker.allow():
            raise HostBreakerOpenError(
                f"Shared circuit breaker for {self.host_breaker_key} is open — "
                f"skipping day-ahead price request for {country_code}"
            )

        try:
            data = await loop.run_in_executor(None, query_func)
        except NoMatchingDataError as e:
            # The platform answered correctly and simply has no rows. That is
            # positive evidence the host is alive, so it CLOSES the breaker —
            # this is often the signal that recovers the run for the siblings.
            if breaker is not None:
                breaker.record_success()
            raise UpstreamNoDataError(
                f"ENTSO-E published no day-ahead prices for {country_code} "
                f"in window {start_timestamp} .. {end_timestamp} (UTC)"
            ) from e
        except Exception:
            # One request per attempt, so one failure per attempt is the
            # single-request analogue of `_retry_single`'s "one per exhausted
            # sub-request" accounting.
            if breaker is not None:
                breaker.record_failure()
            raise
        else:
            if breaker is not None:
                breaker.record_success()

        if data is None or data.empty:
            raise UpstreamNoDataError(
                f"ENTSO-E returned an empty day-ahead price series for "
                f"{country_code} in window {start_timestamp} .. {end_timestamp} (UTC)"
            )

        return data

    def _parse_response(
        self,
        raw_data: pd.Series,
        start_time: datetime,
        end_time: datetime
    ) -> Dict[str, float]:
        """
        Parse ENTSO-E API response to standardized format.

        Args:
            raw_data: Raw pandas Series or DataFrame from API
            start_time: Start of time range (for filtering)
            end_time: End of time range (for filtering)

        Returns:
            Dict mapping ISO timestamp strings to EUR/MWh prices
        """
        data = {}

        try:
            # Handle DataFrame with MultiIndex (newer entsoe-py versions may return this)
            if isinstance(raw_data, pd.DataFrame):
                raw_data = raw_data.iloc[:, 0]

            # Use index-based iteration to avoid .items() issues with TimeRange
            values = raw_data.values
            indices = raw_data.index

            for i in range(len(values)):
                try:
                    price = values[i]
                    timestamp = indices[i]

                    # Handle MultiIndex tuple
                    if isinstance(timestamp, tuple):
                        timestamp = timestamp[0]

                    # Convert to datetime
                    dt = None
                    if hasattr(timestamp, 'to_pydatetime'):
                        dt = timestamp.to_pydatetime()
                    elif hasattr(timestamp, 'start'):
                        # Handle TimeRange objects
                        ts = timestamp.start
                        dt = ts.to_pydatetime() if hasattr(ts, 'to_pydatetime') else ts
                    elif isinstance(timestamp, datetime):
                        dt = timestamp

                    # Skip if we couldn't get a valid datetime
                    if dt is None or not isinstance(dt, datetime):
                        self.logger.debug(f"Skipping: couldn't convert {type(timestamp)} to datetime")
                        continue

                    # Filter to requested time range
                    if start_time <= dt < end_time:
                        amsterdam_dt = normalize_timestamp_to_amsterdam(dt)
                        data[amsterdam_dt.isoformat()] = float(price)

                except (TypeError, AttributeError) as e:
                    self.logger.debug(f"Skipping entry {i}: {e}")
                    continue

        except Exception as e:
            self.logger.warning(f"Error parsing ENTSO-E response: {e}")

        # Fetch returned rows but none fell inside the requested window after
        # parsing → a window/timezone bug in our own code, NOT an upstream gap.
        # Surface it as a genuine failure (retried; escalates to a hard fail if
        # persistent) instead of silently publishing an empty price series —
        # which would evade both the retry loop and the missing-critical gate
        # (#38, review follow-up). A real upstream gap never reaches here:
        # query_day_ahead_prices raises NoMatchingDataError first, translated
        # to UpstreamNoDataError in _fetch_raw_data.
        if not data and len(raw_data) > 0:
            raise ValueError(
                f"ENTSO-E returned {len(raw_data)} rows but none fell within "
                f"[{start_time}, {end_time}) after parsing — likely a window/"
                f"timezone bug, not an upstream gap."
            )

        self.logger.debug(f"Parsed {len(data)} data points from ENTSO-E response")
        return data

    def _get_metadata(self, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        """
        Get metadata for ENTSO-E dataset.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Metadata dictionary
        """
        # Get base metadata from parent class
        metadata = super()._get_metadata(start_time, end_time)

        # Add ENTSO-E-specific metadata
        # Resolution is detected from actual data: NL switched from hourly
        # to 15-min on 1 Oct 2025. We store whatever the API returns.
        metadata.update({
            'country_code': getattr(self, '_country_code', 'NL'),
            'market': 'day-ahead',
            'currency': 'EUR',
            'resolution': 'as-returned',
            'api_version': 'v1.3'
        })

        return metadata


# Example usage and backward compatibility
async def get_Entsoe_data(
    api_key: str,
    country_code: str,
    start_time: datetime,
    end_time: datetime
):
    """
    Backward-compatible function for existing code.

    This maintains the same interface as the old entsoe_client.py
    but uses the new collector architecture internally.

    Args:
        api_key: ENTSO-E API key
        country_code: Country code (e.g., 'NL')
        start_time: Start of time range
        end_time: End of time range

    Returns:
        EnhancedDataSet or None if failed
    """
    collector = EntsoeCollector(api_key=api_key)
    return await collector.collect(
        start_time=start_time,
        end_time=end_time,
        country_code=country_code
    )


# Example usage
async def main():
    """Example usage of EntsoeCollector."""
    import os
    from configparser import ConfigParser
    from zoneinfo import ZoneInfo
    from datetime import timedelta

    # Load API key
    script_dir = os.path.dirname(os.path.abspath(__file__))
    secrets_file = os.path.join(script_dir, '..', 'energy_data_fetchers', 'secrets.ini')

    config = ConfigParser()
    config.read(secrets_file)
    api_key = config.get('api_keys', 'entsoe')

    # Setup time range
    amsterdam_tz = ZoneInfo('Europe/Amsterdam')
    start = datetime.now(amsterdam_tz)
    end = (start + timedelta(days=1)).replace(hour=23, minute=59, second=59)

    # Create collector and fetch data
    collector = EntsoeCollector(api_key=api_key)
    dataset = await collector.collect(start, end, country_code='NL')

    if dataset:
        print(f"Collected {len(dataset.data)} data points")
        print(f"\nFirst 5 prices:")
        for timestamp, price in list(dataset.data.items())[:5]:
            print(f"  {timestamp}: {price} EUR/MWh")

        # Check metrics
        metrics = collector.get_metrics(limit=1)
        print(f"\nCollection metrics:")
        print(f"  Duration: {metrics[0].duration_seconds:.2f}s")
        print(f"  Status: {metrics[0].status.value}")
    else:
        print("Collection failed")


if __name__ == "__main__":
    asyncio.run(main())
