"""
ENTSO-E Generation by Type Collector
------------------------------------
Collects electricity generation by type from ENTSO-E Transparency Platform.

File: collectors/entsoe_generation.py
Created: 2025-12-01
Author: Energy Data Hub Project

Description:
    Implements BaseCollector for ENTSO-E generation by type. Fetches
    forecasted and actual generation for specific fuel types (nuclear, fossil gas,
    etc.). French nuclear availability significantly impacts European electricity prices.

    Key features:
    - Generation by fuel type (MW)
    - Nuclear availability (key price driver)
    - Fossil gas generation (marginal price setter)
    - Multi-country support

Usage:
    from collectors.entsoe_generation import EntsoeGenerationCollector
    from datetime import datetime
    from zoneinfo import ZoneInfo

    collector = EntsoeGenerationCollector(
        api_key="your_api_key",
        generation_types=['nuclear', 'fossil_gas']
    )
    data = await collector.collect(start, end)

API Documentation:
    https://transparency.entsoe.eu/content/static_content/Static%20content/web%20api/Guide.html
    Document types:
    - A71: Generation forecast - day ahead
    - A73: Generation forecast - intraday
    - A75: Actual generation per type
"""

import asyncio
from datetime import datetime
from typing import Any, Dict, List, Optional
import pandas as pd
from entsoe import EntsoePandasClient
from functools import partial

from collectors.base import BaseCollector, RetryConfig, CircuitBreakerConfig
from collectors._entsoe_shared import (
    ENTSOE_API_HOST,
    ENTSOE_BENIGN_EXCEPTIONS,
    drop_issues,
    published_zones,
    record_zone_delivery,
    record_zone_request,
)

AGGREGATED_MISSING_CHECK = 'actual_aggregated_missing'
ALL_TYPES_ZERO_CHECK = 'all_types_zero'
from utils.timezone_helpers import normalize_timestamp_to_amsterdam


class EntsoeGenerationCollector(BaseCollector):
    """
    Collector for ENTSO-E generation by type.

    Fetches generation data by fuel type, with focus on nuclear and
    gas which are key drivers of electricity prices.
    """

    # PSR (Power System Resource) type codes for ENTSO-E
    # See: https://transparency.entsoe.eu/content/static_content/Static%20content/web%20api/Guide.html#_psrtype
    PSR_TYPES = {
        'nuclear': 'B14',
        'fossil_gas': 'B04',
        'fossil_hard_coal': 'B05',
        'fossil_lignite': 'B06',
        'hydro_pumped_storage': 'B10',
        'hydro_run_of_river': 'B11',
        'hydro_reservoir': 'B12',
        'wind_onshore': 'B18',
        'wind_offshore': 'B19',
        'solar': 'B16',
    }

    # Display names
    TYPE_NAMES = {
        'nuclear': 'Nuclear',
        'fossil_gas': 'Fossil Gas',
        'fossil_hard_coal': 'Hard Coal',
        'fossil_lignite': 'Lignite',
        'hydro_pumped_storage': 'Pumped Storage',
        'hydro_run_of_river': 'Run-of-River Hydro',
        'hydro_reservoir': 'Reservoir Hydro',
        'wind_onshore': 'Wind Onshore',
        'wind_offshore': 'Wind Offshore',
        'solar': 'Solar',
    }

    ZONE_NAMES = {
        'FR': 'France',
        'DE_LU': 'Germany-Luxembourg',
        'BE': 'Belgium',
        'NL': 'Netherlands',
    }

    def __init__(
        self,
        api_key: str,
        country_codes: Optional[List[str]] = None,
        generation_types: Optional[List[str]] = None,
        include_forecast: bool = True,
        include_actual: bool = True,
        retry_config: RetryConfig = None,
        circuit_breaker_config: CircuitBreakerConfig = None
    ):
        """
        Initialize ENTSO-E Generation collector.

        Args:
            api_key: ENTSO-E API key
            country_codes: List of country codes (default: ['FR'] for nuclear focus)
            generation_types: List of generation types to fetch (default: ['nuclear'])
                            Options: nuclear, fossil_gas, fossil_hard_coal, etc.
            include_forecast: Fetch day-ahead generation forecast
            include_actual: Fetch actual generation
            retry_config: Optional retry configuration
            circuit_breaker_config: Optional circuit breaker configuration
        """
        super().__init__(
            name="EntsoeGenerationCollector",
            data_type="generation_by_type",
            source="ENTSO-E Transparency Platform API v1.3",
            units="MW",
            retry_config=retry_config,
            circuit_breaker_config=circuit_breaker_config,
            host_breaker_key=ENTSOE_API_HOST,
        )
        self.api_key = api_key
        self.country_codes = country_codes or ['FR']
        self.generation_types = generation_types or ['nuclear']
        self.include_forecast = include_forecast
        self.include_actual = include_actual

        # Validate generation types
        invalid_types = [t for t in self.generation_types if t not in self.PSR_TYPES]
        if invalid_types:
            raise ValueError(f"Invalid generation types: {invalid_types}. Valid: {list(self.PSR_TYPES.keys())}")

        self.logger.info(
            f"Initialized for {self.country_codes}, types: {self.generation_types}, "
            f"forecast={include_forecast}, actual={include_actual}"
        )

    @staticmethod
    def _actual_generation_column(df: pd.DataFrame, type_name: str):
        """The column holding generation of `type_name`, or None.

        A75 columns are 'Nuclear' (flat) or ('Nuclear', 'Actual Aggregated') next to
        ('Nuclear', 'Actual Consumption') (MultiIndex) for zones that report both.
        Consumption is never generation: when Aggregated is absent the type is
        missing, not substituted. Taking the first name match published NL's
        Consumption series as generation on days checked from 2026-10-13: ENTSO-E's
        response lists the two series in an order that changed between queries
        (measured 2026-12-12; entsoe-py keeps the response's order; memory/fmea.md).
        Not covered: a response holding ONLY Consumption comes back with the second
        level dropped (plain 'Fossil Gas'), indistinguishable here; not seen live.
        """
        for col in df.columns:
            if isinstance(col, tuple):
                if type_name.lower() in str(col[0]).lower() and col[-1] == 'Actual Aggregated':
                    return col
            elif type_name.lower() in str(col).lower():
                return col
        return None

    async def _fetch_raw_data(
        self,
        start_time: datetime,
        end_time: datetime,
        **kwargs
    ) -> Dict[str, Dict[str, Any]]:
        """
        Fetch generation data from ENTSO-E.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Dict with country -> {type -> {'forecast': df, 'actual': df}}

        Raises:
            Exception: If API call fails
        """
        record_zone_request(self)
        self._consumption_only = {}  # zone -> types served as Consumption but not Aggregated
        self.logger.debug(
            f"Fetching generation for {self.country_codes}, types: {self.generation_types}"
        )

        start_timestamp = pd.Timestamp(start_time).tz_convert('UTC')
        end_timestamp = pd.Timestamp(end_time).tz_convert('UTC')

        self.logger.debug(f"Query range: {start_timestamp} to {end_timestamp} (UTC)")

        client = EntsoePandasClient(api_key=self.api_key)
        results = {}
        loop = asyncio.get_running_loop()

        for code in self.country_codes:
            country_results = {}

            # Fetch actual generation per type (includes all types in one call)
            if self.include_actual:
                self.logger.debug(f"Fetching actual generation for {code}")

                query_func = partial(
                    client.query_generation,
                    country_code=code,
                    start=start_timestamp,
                    end=end_timestamp,
                    psr_type=None  # Get all types
                )

                actual_df = await self._retry_single(
                    query_func, non_host_exceptions=ENTSOE_BENIGN_EXCEPTIONS
                )

                if actual_df is not None and not actual_df.empty:
                    # ENTSO-E may return Series or DataFrame depending on query
                    if isinstance(actual_df, pd.Series):
                        actual_df = actual_df.to_frame()

                    # Filter to requested types
                    for gen_type in self.generation_types:
                        type_name = self.TYPE_NAMES.get(gen_type, gen_type)
                        column = self._actual_generation_column(actual_df, type_name)
                        if column is None and any(
                            isinstance(c, tuple) and type_name.lower() in str(c[0]).lower()
                            for c in actual_df.columns
                        ):
                            self._consumption_only.setdefault(code, []).append(gen_type)
                        if column is not None:
                            if gen_type not in country_results:
                                country_results[gen_type] = {}
                            country_results[gen_type]['actual'] = actual_df[column]
                            self.logger.debug(f"{code} {gen_type} actual: {len(actual_df)} points")

            # Fetch generation forecast
            if self.include_forecast:
                self.logger.debug(f"Fetching generation forecast for {code}")

                query_func = partial(
                    client.query_generation_forecast,
                    country_code=code,
                    start=start_timestamp,
                    end=end_timestamp
                )

                forecast_df = await self._retry_single(
                    query_func, non_host_exceptions=ENTSOE_BENIGN_EXCEPTIONS
                )

                if forecast_df is not None and not forecast_df.empty:
                    # ENTSO-E may return Series or DataFrame depending on country/query
                    if isinstance(forecast_df, pd.Series):
                        forecast_df = forecast_df.to_frame()

                    for gen_type in self.generation_types:
                        type_name = self.TYPE_NAMES.get(gen_type, gen_type)
                        matching_cols = [
                            c for c in forecast_df.columns
                            if type_name.lower() in str(c).lower()
                        ]
                        if matching_cols:
                            if gen_type not in country_results:
                                country_results[gen_type] = {}
                            country_results[gen_type]['forecast'] = forecast_df[matching_cols[0]]
                            self.logger.debug(f"{code} {gen_type} forecast: {len(forecast_df)} points")

            if country_results:
                results[code] = country_results

        if not results:
            raise ValueError("No generation data returned")

        return results

    def _parse_response(
        self,
        raw_data: Dict[str, Dict[str, Any]],
        start_time: datetime,
        end_time: datetime
    ) -> Dict[str, Dict[str, Any]]:
        """
        Parse ENTSO-E generation response to standardized format.

        Args:
            raw_data: Dict of country -> {type -> {'forecast': Series, 'actual': Series}}
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Dict with structure:
            {
                'FR': {
                    '2025-12-01T00:00:00+01:00': {
                        'nuclear_forecast': 45000.0,
                        'nuclear_actual': 44500.0,
                        'nuclear_availability': 0.72  # % of installed capacity
                    },
                    ...
                }
            }
        """
        # Installed capacity for availability calculation (approximate GW)
        INSTALLED_CAPACITY = {
            'FR': {'nuclear': 61000},  # 61 GW French nuclear
            'BE': {'nuclear': 5900},   # ~5.9 GW Belgian nuclear
            'DE_LU': {'nuclear': 0},   # Germany phased out
        }

        parsed = {}
        self._zero_rows = {}  # zone -> timestamps of its all-types-zero rows
        self._zero_zones = []  # zones whose zero rows are published as served

        for country_code, type_data in raw_data.items():
            country_parsed = {}
            as_served = {}  # every row, all-types-zero ones included
            zero_rows = []  # timestamps where every reported actual is exactly 0

            # Collect all timestamps
            all_timestamps = set()
            for gen_type, data_dict in type_data.items():
                if 'actual' in data_dict:
                    all_timestamps.update(data_dict['actual'].index)
                if 'forecast' in data_dict:
                    all_timestamps.update(data_dict['forecast'].index)

            for timestamp in sorted(all_timestamps):
                dt = timestamp.to_pydatetime()

                if start_time <= dt < end_time:
                    amsterdam_dt = normalize_timestamp_to_amsterdam(dt)
                    ts_key = amsterdam_dt.isoformat()

                    gen_data = {}

                    for gen_type, data_dict in type_data.items():
                        # Get actual
                        if 'actual' in data_dict and timestamp in data_dict['actual'].index:
                            val = data_dict['actual'].loc[timestamp]
                            if pd.notna(val):
                                gen_data[f'{gen_type}_actual'] = float(val)

                        # Get forecast
                        if 'forecast' in data_dict and timestamp in data_dict['forecast'].index:
                            val = data_dict['forecast'].loc[timestamp]
                            if pd.notna(val):
                                gen_data[f'{gen_type}_forecast'] = float(val)

                        # Calculate availability for nuclear
                        if gen_type == 'nuclear':
                            capacity = INSTALLED_CAPACITY.get(country_code, {}).get('nuclear', 0)
                            if capacity > 0:
                                actual = gen_data.get('nuclear_actual', gen_data.get('nuclear_forecast'))
                                if actual is not None:
                                    gen_data['nuclear_availability'] = round(actual / capacity, 3)

                    # Every reported type at exactly 0 at once is an ENTSO-E placeholder,
                    # not generation (#107: NL 12-18 14:15 to 12-19 13:30). Missing, not 0.
                    if gen_data:
                        as_served[ts_key] = dict(gen_data)
                    actuals = [k for k in gen_data if k.endswith('_actual')]
                    if len(actuals) >= 2 and all(gen_data[k] == 0 for k in actuals):
                        zero_rows.append(ts_key)
                        for k in actuals:
                            del gen_data[k]
                        gen_data.pop('nuclear_availability', None)  # derived from the 0

                    if gen_data:
                        country_parsed[ts_key] = gen_data

            if zero_rows:
                self._zero_rows[country_code] = zero_rows
                kept = {k for row in country_parsed.values() for k in row}
                if {k for row in as_served.values() for k in row} - kept:
                    # Losing the zone or one of its fields would read as shape drift,
                    # which blocks the publish of every feed. Keep the zero rows; the
                    # warning says so.
                    country_parsed = as_served
                    self._zero_zones.append(country_code)

            if country_parsed:
                parsed[country_code] = country_parsed
                self.logger.debug(f"{country_code}: Parsed {len(country_parsed)} generation points")

        return parsed

    def _normalize_timestamps(self, data: Dict[str, Dict[str, Any]]) -> Dict[str, Dict[str, Any]]:
        """Timestamps already normalized in _parse_response."""
        return data

    def _validate_data(
        self,
        data: Dict[str, Dict[str, Any]],
        start_time: datetime,
        end_time: datetime
    ) -> tuple[bool, List[str]]:
        """Validate generation data."""
        warnings = []
        # Measured against the parsed data — see collectors/_entsoe_shared.py.
        record_zone_delivery(self, data)
        # A type ENTSO-E served only as 'Actual Consumption' is left out (see
        # _actual_generation_column); say so, or the gap reads as fewer fields.
        drop_issues(self, AGGREGATED_MISSING_CHECK)
        consumption_only = getattr(self, '_consumption_only', None)
        if consumption_only:
            self._add_quality_issue(
                check_name=AGGREGATED_MISSING_CHECK,
                severity='warning',
                message=('ENTSO-E served Consumption but no Aggregated generation for '
                         + '; '.join(f"{z}: {', '.join(t)}" for z, t in sorted(consumption_only.items()))
                         + ' (left out, not substituted)'),
                details={'zones': {z: sorted(t) for z, t in consumption_only.items()}},
            )

        drop_issues(self, ALL_TYPES_ZERO_CHECK)
        zero_rows = getattr(self, '_zero_rows', None)
        if zero_rows:
            self._add_quality_issue(
                check_name=ALL_TYPES_ZERO_CHECK,
                severity='warning',
                message=('ENTSO-E served 0 for every reported generation type at once in '
                         + '; '.join(f"{z}: {len(t)} rows, {t[0]} to {t[-1]}"
                                     + (', published as served, treat as MISSING'
                                        if z in self._zero_zones else ', left out as missing')
                                     for z, t in sorted(zero_rows.items()))),
                details={'zones': {z: {'rows': len(t), 'first': t[0], 'last': t[-1],
                                       'published_as_served': z in self._zero_zones}
                                   for z, t in zero_rows.items()}},
            )

        if not data:
            warnings.append("No generation data collected")
            return False, warnings

        for country_code, country_data in data.items():
            if not country_data:
                warnings.append(f"{country_code}: No data points")
                continue

            if len(country_data) < 12:
                warnings.append(f"{country_code}: Only {len(country_data)} points")

        return len(warnings) == 0, warnings

    def _get_metadata(self, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        """Get metadata for generation dataset."""
        metadata = super()._get_metadata(start_time, end_time)

        # `country_codes` is the DELIVERED set; `zones` stays the full-width
        # name lookup. They disagree on a degraded run; `country_codes` is
        # authoritative. See collectors/_entsoe_shared.py.
        metadata.update({
            'country_codes': published_zones(self),
            'zones': {code: self.ZONE_NAMES.get(code, code) for code in self.country_codes},
            'generation_types': self.generation_types,
            'type_names': {t: self.TYPE_NAMES.get(t, t) for t in self.generation_types},
            'include_forecast': self.include_forecast,
            'include_actual': self.include_actual,
            'resolution': 'hourly',
            'api_version': 'v1.3',
            'description': 'Generation by fuel type from ENTSO-E'
        })

        return metadata


# Example usage
async def main():
    """Example usage of EntsoeGenerationCollector."""
    import os
    from configparser import ConfigParser
    from zoneinfo import ZoneInfo
    from datetime import timedelta

    script_dir = os.path.dirname(os.path.abspath(__file__))
    secrets_file = os.path.join(script_dir, '..', 'secrets.ini')

    config = ConfigParser()
    config.read(secrets_file)
    api_key = config.get('api_keys', 'entsoe')

    amsterdam_tz = ZoneInfo('Europe/Amsterdam')
    start = datetime.now(amsterdam_tz).replace(hour=0, minute=0, second=0, microsecond=0)
    end = start + timedelta(days=1)

    # Focus on French nuclear (key price driver)
    collector = EntsoeGenerationCollector(
        api_key=api_key,
        country_codes=['FR'],
        generation_types=['nuclear'],
        include_actual=True,
        include_forecast=True
    )
    dataset = await collector.collect(start, end)

    if dataset:
        print(f"Collected generation data for {len(dataset.data)} countries")
        for country, data in dataset.data.items():
            print(f"\n{country} ({collector.ZONE_NAMES.get(country, country)}):")
            for ts, values in list(data.items())[:5]:
                print(f"  {ts}:")
                for k, v in values.items():
                    if 'availability' in k:
                        print(f"    {k}: {v*100:.1f}%")
                    else:
                        print(f"    {k}: {v:.0f} MW")
    else:
        print("Collection failed")


if __name__ == "__main__":
    asyncio.run(main())
