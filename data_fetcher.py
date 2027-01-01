"""
Internet data acquisition for energy applications
--------------------------------------------------
Part of the Energy Data Integration Project at HAN University of Applied Sciences.

File: data_fetcher.py
Created: 2024-10-19
Updated: 2025-10-25

Author: Jeroen Veen
        HAN University of Applied Sciences
        Arnhem, the Netherlands
Contributors:        

Copyright (c) 2024 HAN University of Applied Sciences
All rights reserved.

This source code is licensed under the MIT license found in the
LICENSE file in the root directory of this source tree.

Project Contributors:
    - HAN H2 LAB IPKW Development Team
    Initial development and integration with energy conversion systems

Description:
    Main orchestrator for fetching energy data for electricity price prediction.
    Collects national/regional data including day-ahead prices, wind/solar generation,
    grid balance, and multi-location weather data affecting supply and demand.

    Uses the new BaseCollector architecture (Phase 4) with:
    - Automatic retry with exponential backoff
    - Structured logging with correlation IDs
    - Timestamp normalization to Europe/Amsterdam
    - Data validation and quality checks
    - Performance metrics tracking

Dependencies:
    - aiohttp: For async HTTP requests
    - pytz: Timezone handling
    - pandas: Data manipulation
    - cryptography: Data encryption/decryption
    Required local packages:
    - utils.*
    - collectors.* (new architecture)

Usage:
    Can be run directly:
        python data_fetcher.py
    Or imported as a module:
        from data_fetcher import main
        asyncio.run(main())

Notes:
    - Requires configuration in secrets.ini for API keys
    - Implements automated retry mechanisms for API failures
    - Supports both encrypted and unencrypted data storage
    - All timestamps handled in UTC and converted to local timezone
"""
import os
import sys
import json
import copy
import shutil
import configparser
from collections.abc import Awaitable
from typing import Any, Dict
from datetime import datetime, timedelta
import asyncio
import logging
import base64
import platform

from utils.helpers import ensure_output_directory, load_settings, load_secrets, save_data_file, load_data_file
from utils.data_quality import (
    validate_pipeline,
    update_upstream_empty_streaks,
    escalated_upstream_feeds,
    UPSTREAM_EMPTY_ESCALATION_RUNS,
    PRESENT_EMPTY_GRACE_FEEDS,
    present_empty_feeds,
    issue_keys,
    update_issue_streaks,
    persistent_issues,
    PERSISTENT_ISSUE_RUNS,
)
from utils.data_types import CombinedDataSet, EnhancedDataSet
from utils.previous_run import latest_run_before, load_run
from utils.timezone_helpers import get_timezone_and_country
from utils.secure_data_handler import SecureDataHandler
from utils.calendar_features import get_calendar_features_for_range, get_upcoming_holidays
from utils.schema_registry import CURRENT_SCHEMA_VERSION
from utils.shape_signature import (
    signatures_for_published_feeds,
    append_shape_observation,
    OBSERVATIONS_FILENAME,
)
from utils.span_signature import (
    spans_for_published_feeds,
    evaluate_spans,
    describe_shortfalls,
)
# New collector architecture imports
from collectors import (
    EntsoeCollector,
    EntsoeWindCollector,
    EntsoeFlowsCollector,
    EntsoeLoadCollector,
    EntsoeGenerationCollector,
    EntsoeHydroCollector,
    EntsoeCapacityCollector,
    EnergyZeroCollector,
    EpexCollector,
    ElspotCollector,
    LuchtmeetnetCollector,
    TennetCollector,
    NedCollector,
    NedForecastCollector,
    OpenMeteoSolarCollector,
    OpenMeteoWeatherCollector,
    MarketProxyCollector,
    GieStorageCollector,
    EntsogFlowsCollector,
    RetryConfig
)
from collectors.openmeteo_offshore_wind import OpenMeteoOffshoreWindCollector
from collectors._host_breaker import all_breakers

# Constants
LOGGING_FILE_NAME = 'energy_data_fetcher.log'
SETTINGS_FILE_NAME = 'settings.ini'
SECRETS_FILE_NAME = 'secrets.ini'
OUTPUT_FOLDER_NAME = 'data'
output_path = os.path.join(os.getcwd(), OUTPUT_FOLDER_NAME)

# Retry settings for critical collectors
RETRY_DELAY_SECONDS = 300  # 5 minutes between retry rounds
MAX_RETRY_ROUNDS = 3       # Up to 3 retry rounds for failed critical collectors

# Critical datasets — if these are still missing (as a genuine failure, not an
# upstream gap) after the retry rounds, fail the run (SystemExit(1)).
#
# NOTE — this set is INTENTIONALLY distinct from the quality-report's
# `'critical'` severity in utils.data_quality.DATASET_MISSING_SEVERITY
# (= {entsoe, energy_zero}, a "stable contract" locked by a test):
#   - CRITICAL_DATASETS = the run-failing / retry set here (NL + DE day-ahead:
#     the ENTSO-E feeds we actively retry and hard-gate on).
#   - DATASET_MISSING_SEVERITY 'critical' = the set whose absence makes the CI
#     quality gate block publish (NL ENTSO-E + EnergyZero fallback).
# They overlap only on 'entsoe'. entsoe_de hard-fails the run but is 'info' in
# the quality report by design (German day-ahead is a coupled/secondary signal,
# not a CI-publish blocker); energy_zero blocks the CI gate but has no retry
# machinery here. Keep the two lists deliberately separate — do not "unify".
CRITICAL_DATASETS = {'entsoe', 'entsoe_de'}


# Per-location Luchtmeetnet metadata fields preserved (per-station) under
# `metadata['stations'][<loc>]` in the buurt air-quality envelope.
# `components` is the list of pollutants the station actually measures —
# critical for downstream consumers to validate that a station reports the
# pollutant they're looking at (PR #20 review HIGH-2).
_BUURT_AIR_STATION_FIELDS = (
    'station', 'station_location', 'station_latitude',
    'station_longitude', 'requested_latitude', 'requested_longitude',
    'city', 'components',
)


def resolve_collection_day(current_time: datetime, anchor_date: str | None = None) -> datetime:
    """Return local midnight of the day this run collects for.

    Without an anchor this is midnight of ``current_time``'s own day. With
    ``anchor_date`` (``YYYY-MM-DD``, COLLECTION_DATE: the slot's date from
    scripts/run_collection.sh, or date(now - 13:23 UTC) on a manual
    dispatch of the workflow) it is midnight of THAT day in
    ``current_time``'s timezone.

    Why: a run can start after midnight (GitHub's cron started hours late,
    and sadalsuud retries into the small hours). Run 37381385635 started
    22:16 UTC on 2026-10-05 = 00:16 Amsterdam on 10-06, so the window rolled
    to 10-06..10-07, tomorrow's day-ahead data did not exist yet,
    generation_forecast came back empty and the drift gate lost the publish.
    Anchoring keeps a late run on the day it was meant for.
    """
    if anchor_date:
        day = datetime.strptime(anchor_date, '%Y-%m-%d')
        return day.replace(tzinfo=current_time.tzinfo)
    return current_time.replace(hour=0, minute=0, second=0, microsecond=0)


def redact_known_secrets(text: str, secrets_config) -> str:
    """Replace every configured secret value in `text` with [redacted].

    The quality report is PLAINTEXT in a public repo and now carries upstream
    error excerpts. scrub_excerpt() redacts by pattern, which misses a short
    key echoed in prose (Alpha Vantage keys are 16 chars); this is the
    backstop by value. Values under 6 characters are skipped: too likely to
    match ordinary text, and no key here is that short.
    """
    values = set()
    try:
        for section in secrets_config.sections():
            for _, value in secrets_config.items(section):
                if isinstance(value, str) and len(value.strip()) >= 6:
                    values.add(value.strip())
    except Exception:  # a redaction fault must not cost the publish
        logging.warning("Could not read secrets for report redaction")
    for value in sorted(values, key=len, reverse=True):
        text = text.replace(value, '[redacted]')
    return text


def quality_report_payload(report_dict: dict, collection_day: datetime) -> dict:
    """Return the published quality report with ``slot_date`` leading it.

    ``slot_date`` (``YYYY-MM-DD``) names the day this run collected for: the
    slot's date on sadalsuud, date(now - 13:23 UTC) on a manual workflow
    dispatch (both via COLLECTION_DATE). For slot D, entsoe covers delivery days D and D+1 (Amsterdam),
    D+1 being the auction held on D. ``timestamp`` stays the publish time.

    Why: the report is the one plaintext file Augur reads, and a late run
    publishes in the next day's small hours (12-07 slot at 03:05Z on 12-08),
    so arrival time cannot say which slot a publish belongs to (augur#46).
    scripts/run_collection.sh's same-slot check also reads this field. Additive and
    unversioned: the report carries no schema_version, so no bump.
    """
    return {'slot_date': collection_day.strftime('%Y-%m-%d'), **report_dict}


# Buurt-level (Dutch neighbourhood) centroids for FyE B1 short-horizon
# supply/demand forecasting at Lifeport Arnhem-Velp scale. Added 2026-06-05;
# centroids computed from CBS Wijken en Buurten polygons in
# FyE/data/external/{buurt}/2026-XX-XX/-wijkenbuurten.geojson. Elderveld is the
# average of CBS-classified Elderveld-Noord and Elderveld-Zuid (both
# Arnhem-Zuid); Open-Meteo's ~9 km ECMWF grid cannot distinguish them anyway.
# Module-level so scripts/backfill_missed_run.py imports the same list.
BUURT_LOCATIONS = [
    {"name": "Elsweide_Arnhem_NL",  "lat": 51.98955, "lon": 5.95470},
    {"name": "Elderveld_Arnhem_NL", "lat": 51.96069, "lon": 5.86010},
]


def assemble_buurt_air_envelope(buurt_locations, buurt_aq_data):
    """Combine per-location Luchtmeetnet datasets into one EnhancedDataSet.

    Issue #17: the air-quality buurt feed previously used a CombinedDataSet,
    which serialises to ``{version, loc1: {...}, loc2: {...}}`` — location
    keys at the root, no top-level ``metadata``/``data`` envelope. The
    weather and solar buurt feeds publish as ``{metadata, data: {loc: {...}}}``.
    This mismatch silently broke FyE's consumer (saw ``available: []``)
    after PR #10's cron ran. Returning a single EnhancedDataSet with
    ``data`` keyed by location pins the envelope to the same shape as the
    other two buurt feeds.

    Per-location station info (RIVM station number, coordinates, city,
    components) is preserved in ``metadata['stations'][<loc>]``. Per-
    location ``collector_quality_issues`` are aggregated into top-level
    ``metadata['collector_quality_issues']`` with ``details['location']``
    tagged, so the pipeline data-quality gate (PR #16 wiring) still sees
    them after the flatten.

    Defensive copies: the envelope's ``data`` and aggregated ``issues``
    are deep-copied from the source datasets, so subsequent mutations on
    either side cannot poison the other (PR #20 review HIGH/MEDIUM).

    Args:
        buurt_locations: list of dicts with at least a ``name`` key.
        buurt_aq_data: list of EnhancedDataSet (or None on per-buurt
            collector failure), same length and order as ``buurt_locations``.

    Returns:
        EnhancedDataSet ready for save_data_file, or None when none of the
        per-location collectors returned data.

    Raises:
        ValueError: if input lists have different lengths (would indicate
            a wiring mistake in the orchestrator; silent ``zip`` truncation
            would otherwise drop the tail without notice).
    """
    if len(buurt_locations) != len(buurt_aq_data):
        raise ValueError(
            f"assemble_buurt_air_envelope: input length mismatch — "
            f"{len(buurt_locations)} locations vs {len(buurt_aq_data)} "
            f"results. Check the orchestrator's task wiring."
        )

    buurt_air_data = {}
    buurt_air_stations = {}
    buurt_air_quality_issues = []
    for loc, aq_ds in zip(buurt_locations, buurt_aq_data):
        if not aq_ds:
            continue
        # Deep-copy the per-location data so subsequent mutations on the
        # collector's `aq_ds.data` (e.g., a future debug logger updating
        # it in place) cannot poison the published envelope (PR #20
        # review MEDIUM).
        buurt_air_data[loc['name']] = copy.deepcopy(aq_ds.data)
        buurt_air_stations[loc['name']] = {
            k: aq_ds.metadata.get(k) for k in _BUURT_AIR_STATION_FIELDS
        }
        for issue in (aq_ds.metadata.get('collector_quality_issues') or []):
            # Deep-copy so adding `details.location` here does NOT mutate
            # the collector's original issue dict (PR #20 review HIGH).
            tagged = copy.deepcopy(issue)
            tagged.setdefault('details', {})['location'] = loc['name']
            buurt_air_quality_issues.append(tagged)

    if not buurt_air_data:
        return None

    # `locations` mirrors `data.keys()` deliberately: consumers reading only
    # the metadata block (without traversing `data`) get the list directly,
    # matching weather/solar buurt feed convention.
    air_metadata = {
        'data_type': 'air',
        'source': 'Luchtmeetnet API',
        'units': 'µg/m³',
        'locations': list(buurt_air_data.keys()),
        'stations': buurt_air_stations,
    }
    if buurt_air_quality_issues:
        air_metadata['collector_quality_issues'] = buurt_air_quality_issues
    return EnhancedDataSet(metadata=air_metadata, data=buurt_air_data)


# Setup logging with UTF-8 encoding (Windows console defaults to cp1252)
_stream_handler = logging.StreamHandler()
_stream_handler.stream = open(sys.stdout.fileno(), mode='w', encoding='utf-8', closefd=False)
logging.basicConfig(
    level=logging.DEBUG,
    format='%(asctime)s %(levelname)s %(message)s',
    handlers=[
        _stream_handler,
        logging.FileHandler(os.path.join(output_path, LOGGING_FILE_NAME), encoding='utf-8')]
    )

async def main() -> None:
    """Main function to orchestrate the data fetching and writing process."""
    script_dir = os.path.dirname(os.path.abspath(__file__))
    ensure_output_directory(output_path)

    try:
        config = load_settings(script_dir, SETTINGS_FILE_NAME)
        latitude = float(config.get('location', 'latitude'))
        longitude = float(config.get('location', 'longitude'))
        timezone, country_code = get_timezone_and_country(latitude, longitude)
        encryption = bool(config.getint('data', 'encryption'))

        config = load_secrets(script_dir, SECRETS_FILE_NAME)
        entsoe_api_key = config.get('api_keys', 'entsoe')
        tennet_api_key = config.get('api_keys', 'tennet')
        # The optional-key blocks below catch only the specific missing-key
        # errors, so genuine config-loading failures (missing file, parse error)
        # propagate as crashes instead of being silently swallowed.
        # NED.nl API key (optional - only available after registration approval)
        try:
            ned_api_key = config.get('api_keys', 'ned')
        except (configparser.NoSectionError, configparser.NoOptionError):
            ned_api_key = None
            logging.info("NED.nl API key not configured - skipping NED.nl collection")

        # Alpha Vantage API key (optional - for carbon/gas price proxies)
        try:
            alpha_vantage_api_key = config.get('api_keys', 'alpha_vantage')
        except (configparser.NoSectionError, configparser.NoOptionError):
            alpha_vantage_api_key = None
            logging.info("Alpha Vantage API key not configured - skipping market proxies")

        # GIE API key (optional - for gas storage data)
        try:
            gie_api_key = config.get('api_keys', 'gie')
        except (configparser.NoSectionError, configparser.NoOptionError):
            gie_api_key = None
            logging.info("GIE API key not configured - skipping gas storage collection")
        encryption_key = base64.b64decode(config.get('security_keys', 'encryption'))
        hmac_key = base64.b64decode(config.get('security_keys', 'hmac'))
        handler = SecureDataHandler(encryption_key, hmac_key)

        # Strategic locations for pan-European weather (Model A - price prediction)
        strategic_locations = [
            # Germany - Most important (50%+ of EU renewable capacity)
            {"name": "Hamburg_DE", "lat": 53.5511, "lon": 9.9937},      # North German wind belt
            {"name": "Munich_DE", "lat": 48.1351, "lon": 11.5820},      # South German solar belt

            # Netherlands - Our market
            {"name": "Arnhem_NL", "lat": 51.9851, "lon": 5.8987},       # Local + central NL
            {"name": "IJmuiden_NL", "lat": 52.4608, "lon": 4.6262},     # Offshore wind proxy

            # Belgium - Coupled market
            {"name": "Brussels_BE", "lat": 50.8503, "lon": 4.3517},     # Market coupling

            # Denmark - Wind powerhouse
            {"name": "Esbjerg_DK", "lat": 55.4760, "lon": 8.4516},      # North Sea wind
        ]

        # Offshore wind farm locations - actual open-sea coordinates
        # These are fetched via Open-Meteo (supports offshore)
        offshore_wind_locations = [
            # Dutch offshore wind farms
            {"name": "Borssele_NL", "lat": 51.7000, "lon": 3.0000},      # Borssele wind farm area (1.5 GW)
            {"name": "HollandseKust_NL", "lat": 52.5000, "lon": 4.2000}, # Hollandse Kust (3.5 GW planned)
            {"name": "Gemini_NL", "lat": 54.0361, "lon": 5.9625},        # Gemini wind farm (600 MW)
            {"name": "IJmuidenVer_NL", "lat": 52.8500, "lon": 3.5000},   # IJmuiden Ver (4 GW planned)

            # German Bight (major capacity)
            {"name": "HelgolandCluster_DE", "lat": 54.2000, "lon": 7.5000},  # German offshore cluster
            {"name": "BorkumRiffgrund_DE", "lat": 53.9667, "lon": 6.5500},   # Borkum Riffgrund area

            # UK Dogger Bank (world's largest offshore wind farm)
            {"name": "DoggerBank_UK", "lat": 54.7500, "lon": 2.5000},    # Dogger Bank (3.6 GW)

            # Danish North Sea
            {"name": "HornsRev_DK", "lat": 55.4833, "lon": 7.8500},      # Horns Rev wind farms

            # Belgian offshore
            {"name": "NorthSeaBE_BE", "lat": 51.5833, "lon": 2.8000},    # Belgian offshore cluster
        ]

        # Onshore only; the offshore points have their own collector
        all_weather_locations = strategic_locations

        # Solar production locations for supply prediction
        # High solar density areas in NL and neighboring countries
        solar_locations = [
            # Netherlands - high solar density provinces
            {"name": "Rotterdam_NL", "lat": 51.9225, "lon": 4.4792},      # Zuid-Holland (highest density)
            {"name": "Eindhoven_NL", "lat": 51.4416, "lon": 5.4697},      # Noord-Brabant (high density)
            {"name": "Lelystad_NL", "lat": 52.5185, "lon": 5.4714},       # Flevoland (large solar farms)
            {"name": "Groningen_NL", "lat": 53.2194, "lon": 6.5665},      # Northern NL coverage

            # Germany - major solar capacity
            {"name": "Munich_DE", "lat": 48.1351, "lon": 11.5820},        # Bavaria (highest solar)
            {"name": "Stuttgart_DE", "lat": 48.7758, "lon": 9.1829},      # Baden-Württemberg

            # Belgium
            {"name": "Antwerp_BE", "lat": 51.2194, "lon": 4.4025},        # Flanders solar
        ]

        # Population centers for demand prediction (temperature affects heating/cooling demand)
        # Major cities weighted by population for aggregated demand estimation
        population_centers = [
            # Netherlands - major population centers (17.5M total)
            {"name": "Amsterdam_NL", "lat": 52.3676, "lon": 4.9041, "population": 872680},
            {"name": "Rotterdam_NL", "lat": 51.9225, "lon": 4.4792, "population": 651446},
            {"name": "The_Hague_NL", "lat": 52.0705, "lon": 4.3007, "population": 545838},
            {"name": "Utrecht_NL", "lat": 52.0907, "lon": 5.1214, "population": 361924},
            {"name": "Eindhoven_NL", "lat": 51.4416, "lon": 5.4697, "population": 238478},
            {"name": "Groningen_NL", "lat": 53.2194, "lon": 6.5665, "population": 233273},

            # Germany - key population centers in coupled market regions
            {"name": "Dusseldorf_DE", "lat": 51.2277, "lon": 6.7735, "population": 620523},   # Near NL border
            {"name": "Cologne_DE", "lat": 50.9375, "lon": 6.9603, "population": 1083498},    # Rhineland
            {"name": "Hamburg_DE", "lat": 53.5511, "lon": 9.9937, "population": 1906411},    # North Germany

            # Belgium - coupled market
            {"name": "Brussels_BE", "lat": 50.8503, "lon": 4.3517, "population": 1222637},
            {"name": "Antwerp_BE", "lat": 51.2194, "lon": 4.4025, "population": 530630},
        ]

        buurt_locations = BUURT_LOCATIONS

        # Calculate day boundaries for proper day-ahead forecasting
        current_time = datetime.now(timezone)

        # Start from beginning of the collection day — the scheduled day on a
        # late cron run, otherwise the current day (see resolve_collection_day)
        anchor_date = os.environ.get('COLLECTION_DATE') or None
        today = resolve_collection_day(current_time, anchor_date)
        if anchor_date and today.date() != current_time.date():
            logging.warning(
                f"Late scheduled run: local date is {current_time.date()}, "
                f"collecting for the scheduled day {today.date()} (COLLECTION_DATE)"
            )

        # End at end of tomorrow (23:59:59) - for standard forecasts
        tomorrow = today + timedelta(days=2) - timedelta(seconds=1)

        # Extended horizon (10 days) - for Model A price prediction
        ten_days_ahead = today + timedelta(days=10)

        # Extended horizon for buurt-level forecasting (16 days, Open-Meteo cap) —
        # serves FyE B1 "hours, days, weeks" short-horizon use case.
        sixteen_days_ahead = today + timedelta(days=16)

        # Yesterday for historical data (previous 24 hours)
        yesterday = today - timedelta(days=1)

        # GIE gas storage has ~2-3 day publication delay, query older data
        gie_end = today - timedelta(days=2)  # 2 days ago (most recent available)
        gie_start = today - timedelta(days=9)  # 9 days ago (week of data)

        # ENTSO-E A72 hydro reservoirs publish weekly with ~2-3 week lag.
        # 12-week window matches the smoke-test pattern in issue #3 and
        # yields ~10 fresh weekly points per zone after lag.
        hydro_start = today - timedelta(weeks=12)

        # Initialize collectors with new architecture.
        # Separate ENTSO-E instances for NL and DE_LU: they run concurrently
        # and each carries its own `last_run_no_upstream_data` flag, which we
        # read afterwards to tell an upstream gap from a collector failure.
        entsoe_collector = EntsoeCollector(api_key=entsoe_api_key)
        entsoe_collector_de = EntsoeCollector(api_key=entsoe_api_key)
        energy_zero_collector = EnergyZeroCollector()
        epex_collector = EpexCollector()
        elspot_collector = ElspotCollector()
        # Open-Meteo Weather collector for strategic CWE+DK price-coupling
        # locations. 10-day horizon, matching the downstream dashboard chart titles.
        openmeteo_strategic_collector = OpenMeteoWeatherCollector(
            locations=all_weather_locations,
            forecast_days=10
        )

        tennet_collector = TennetCollector(api_key=tennet_api_key)

        # Open-Meteo Offshore Wind collector (FREE - no API key needed)
        # Uses actual offshore coordinates - Open-Meteo's global models support open-sea locations
        openmeteo_offshore_wind_collector = OpenMeteoOffshoreWindCollector(
            locations=offshore_wind_locations,
            forecast_days=10  # 10-day forecast for price prediction
        )

        # ENTSO-E Wind Generation Forecast collector (for price prediction)
        entsoe_wind_collector = EntsoeWindCollector(
            api_key=entsoe_api_key,
            country_codes=['NL', 'DE_LU', 'BE', 'DK_1']  # Key wind markets affecting NL prices
        )

        # NED.nl collector for Dutch energy production (solar, wind onshore/offshore)
        # Only initialize if API key is available (requires registration approval)
        ned_collector = None
        ned_forecast_collector = None
        if ned_api_key:
            ned_forecast_collector = NedForecastCollector(api_key=ned_api_key)
            ned_collector = NedCollector(
                api_key=ned_api_key,
                energy_types=['solar', 'wind_onshore', 'wind_offshore'],
                include_forecast=True,
                include_actual=True,
                granularity='15min'  # Match ENTSO-E 15-min resolution (since Oct 2025)
            )

        # Open-Meteo Solar collector for multi-location solar irradiance (FREE - no API key)
        # Solar irradiance affects electricity SUPPLY through solar panel production
        openmeteo_solar_collector = OpenMeteoSolarCollector(
            locations=solar_locations,
            forecast_days=7  # 7-day solar forecast
        )

        # Open-Meteo Weather collector for demand prediction (FREE - no API key)
        # Temperature at population centers affects electricity DEMAND (heating/cooling)
        openmeteo_weather_collector = OpenMeteoWeatherCollector(
            locations=population_centers,
            forecast_days=7  # 7-day weather forecast
        )

        # Open-Meteo Weather collector for buurt-level neighbourhoods (FyE B1).
        # 16-day horizon (Open-Meteo cap) to serve "hours / days / weeks"
        # short-horizon supply-and-demand forecasting at neighbourhood scale.
        # Output file: weather_forecast_buurt.json (not consumed by augur).
        openmeteo_buurt_collector = OpenMeteoWeatherCollector(
            locations=buurt_locations,
            forecast_days=16
        )

        # Open-Meteo Solar collector for buurt-level neighbourhoods (FyE B1).
        # Provides GHI/DNI/DHI at Elsweide + Elderveld for buurt-PV supply
        # forecasting — `cloud_cover` alone (in weather feed) is a first-order
        # PV proxy, but proper PV models consume the W/m^2 irradiance signals.
        # 16-day horizon to match the weather feed. Output: solar_forecast_buurt.json.
        openmeteo_solar_buurt_collector = OpenMeteoSolarCollector(
            locations=buurt_locations,
            forecast_days=16
        )

        # Luchtmeetnet air-quality collectors per buurt (FyE B1 transdisciplinary
        # signal — energy-health nexus, EV/heat-pump co-benefits framing). Single-
        # location collector, so one instance per buurt; both snap to nearest
        # RIVM monitoring station. Outputs combined into air_quality_buurt.json.
        # Last-24h historical readings (not a forecast).
        luchtmeetnet_buurt_collectors = [
            LuchtmeetnetCollector(latitude=loc['lat'], longitude=loc['lon'])
            for loc in buurt_locations
        ]

        # ENTSO-E Cross-border flows collector (FREE - uses existing API key)
        # Import/export flows directly impact local electricity prices
        # Use longer retry delays (30s initial, up to 120s) to handle temporary 503 errors
        entsoe_flows_collector = EntsoeFlowsCollector(
            api_key=entsoe_api_key,
            retry_config=RetryConfig(
                max_attempts=5,       # Try 5 times instead of 3
                initial_delay=30.0,   # Wait 30 seconds before first retry
                max_delay=120.0,      # Cap at 2 minutes between retries
                exponential_base=1.5  # Gentler backoff: 30s, 45s, 67s, 100s, 120s
            )
        )

        # ENTSO-E Load forecast collector (FREE - uses existing API key)
        # Load (demand) is a key driver of electricity prices
        entsoe_load_collector = EntsoeLoadCollector(
            api_key=entsoe_api_key,
            country_codes=['NL', 'DE_LU'],  # NL and Germany
            include_actual=True
        )

        # ENTSO-E Generation collector for French nuclear (FREE - uses existing API key)
        # French nuclear availability significantly impacts European electricity prices
        entsoe_generation_collector = EntsoeGenerationCollector(
            api_key=entsoe_api_key,
            country_codes=['FR'],  # France - largest nuclear fleet in Europe
            generation_types=['nuclear'],
            include_forecast=False,  # 0 of 406 archived files ever carried nuclear_forecast (#104)
            include_actual=True
        )

        # ENTSO-E Generation Mix collector for full fuel type breakdown (FREE - uses existing API key)
        # Knowing which plants are running determines the merit order and predicts electricity prices
        entsoe_genmix_collector = EntsoeGenerationCollector(
            api_key=entsoe_api_key,
            country_codes=['NL', 'DE_LU', 'BE'],
            generation_types=[
                'nuclear', 'fossil_gas', 'fossil_hard_coal',
                'wind_onshore', 'wind_offshore', 'solar',
                # The two hydro types never match ENTSO-E's names and are never published
                # (#104). Kept: removing them drops metadata.type_names keys, which the
                # drift tripwire blocks as a shape change. They cost no extra request.
                'hydro_run_of_river', 'hydro_reservoir',
            ],
            include_forecast=False,  # A75 actual generation per type
            include_actual=True
        )

        # ENTSO-E Nordic hydro reservoir collector (A72 — weekly cadence).
        # Reservoir levels in NO/SE drive Nordic hydro output and propagate
        # into Dutch import prices via cross-border flows. Issue #3.
        entsoe_hydro_collector = EntsoeHydroCollector(api_key=entsoe_api_key)

        # Market Proxy collector for carbon and gas prices (requires Alpha Vantage API key)
        # Carbon and gas prices are key drivers of electricity prices
        market_proxy_collector = None
        if alpha_vantage_api_key:
            market_proxy_collector = MarketProxyCollector(
                api_key=alpha_vantage_api_key,
                cache_dir=output_path
            )

        # GIE Storage collector for gas storage levels (requires GIE API key)
        # Gas storage levels affect gas prices and electricity prices (gas-fired plants)
        gie_collector = None
        if gie_api_key:
            gie_collector = GieStorageCollector(
                api_key=gie_api_key,
                country_code='NL'
            )

        # ENTSOG Flows collector for gas flow data (no API key required)
        # Gas import/export flows affect gas availability and prices
        entsog_flows_collector = EntsogFlowsCollector(country_code='NL')

        # Collect data from all sources (national/regional for price prediction).
        # Named (key, coroutine) pairs — results are reassembled into a dict
        # after gather, so adding/removing a task requires no index accounting.
        task_specs: list[tuple[str, Any, Awaitable]] = [
            ('entsoe_nl', entsoe_collector, entsoe_collector.collect(today, tomorrow, country_code=country_code)),
            ('entsoe_de', entsoe_collector_de, entsoe_collector_de.collect(today, tomorrow, country_code='DE_LU')),  # German prices (coupled market)
            ('energy_zero', energy_zero_collector, energy_zero_collector.collect(today, tomorrow)),
            ('epex', epex_collector, epex_collector.collect(today, tomorrow)),
            ('strategic_weather', openmeteo_strategic_collector, openmeteo_strategic_collector.collect(today, ten_days_ahead)),  # 10-day, strategic CWE+DK
            ('elspot', elspot_collector, elspot_collector.collect(today, tomorrow, country_code=country_code)),
            ('tennet', tennet_collector, tennet_collector.collect(yesterday, today)),  # TenneT data has a delay
            ('entsoe_wind', entsoe_wind_collector, entsoe_wind_collector.collect(today, tomorrow)),  # Wind generation forecasts
            ('solar', openmeteo_solar_collector, openmeteo_solar_collector.collect(today, ten_days_ahead)),  # Solar irradiance for supply
            ('demand_weather', openmeteo_weather_collector, openmeteo_weather_collector.collect(today, ten_days_ahead)),  # Demand weather (temperature)
            ('offshore_wind', openmeteo_offshore_wind_collector, openmeteo_offshore_wind_collector.collect(today, ten_days_ahead)),
            ('entsoe_flows', entsoe_flows_collector, entsoe_flows_collector.collect(yesterday, today)),  # Cross-border flows (historical)
            ('entsoe_load', entsoe_load_collector, entsoe_load_collector.collect(today, tomorrow)),  # Load forecasts
            ('entsoe_generation', entsoe_generation_collector, entsoe_generation_collector.collect(today, tomorrow)),  # French nuclear generation
            ('entsoe_genmix', entsoe_genmix_collector, entsoe_genmix_collector.collect(yesterday, today)),  # Full generation mix (NL, DE, BE)
            ('entsoe_hydro', entsoe_hydro_collector, entsoe_hydro_collector.collect(hydro_start, today)),  # Nordic hydro reservoirs (#3, weekly)
            ('buurt_weather', openmeteo_buurt_collector, openmeteo_buurt_collector.collect(today, sixteen_days_ahead)),  # FyE B1, 16-day
            ('buurt_solar', openmeteo_solar_buurt_collector, openmeteo_solar_buurt_collector.collect(today, sixteen_days_ahead)),  # FyE B1, 16-day
        ]

        # Buurt air quality — one collector per location, historical 24h window.
        # Keys are positional within the buurt_locations list (preserved on unpack).
        for i, c in enumerate(luchtmeetnet_buurt_collectors):
            task_specs.append((f'buurt_aq_{i}', c, c.collect(yesterday, today)))

        # Optionals — only present when an API key is configured.
        if ned_collector:
            task_specs.append(('ned', ned_collector, ned_collector.collect(today, tomorrow)))
            task_specs.append(('ned_forecast', ned_forecast_collector, ned_forecast_collector.collect(today, ten_days_ahead)))
        if market_proxy_collector:
            task_specs.append(('market_proxy', market_proxy_collector, market_proxy_collector.collect(today, today)))
        # Note: GIE AGSI+ has ~2-3 day publication delay, so we query older dates
        if gie_collector:
            task_specs.append(('gie_storage', gie_collector, gie_collector.collect(gie_start, gie_end)))

        # ENTSOG gas flows — always collected (no API key required)
        task_specs.append(('entsog_flows', entsog_flows_collector, entsog_flows_collector.collect(yesterday, today)))

        # NOTE: deliberately NOT using return_exceptions=True.
        # BaseCollector.collect() traps internally and returns None on failure
        # (see collectors/base.py). The downstream `if X_data:` truthiness
        # checks rely on this — they would falsely pass for a non-None
        # exception object if gather started surfacing exceptions. Don't
        # change this flag without also adding explicit isinstance(_, BaseException)
        # checks before the per-collector save blocks.
        keys, owners, coros = zip(*task_specs)
        result_list = await asyncio.gather(*coros)
        results: dict[str, Any] = dict(zip(keys, result_list))
        task_owners = dict(zip(keys, owners))  # for collector_errors, read at report time

        # Named extraction — no index accounting, no slice math.
        entsoe_data = results['entsoe_nl']
        entsoe_de_data = results['entsoe_de']
        energy_zero_data = results['energy_zero']
        epex_data = results['epex']
        strategic_weather_data = results['strategic_weather']
        elspot_data = results['elspot']
        tennet_data = results['tennet']
        entsoe_wind_data = results['entsoe_wind']
        solar_data = results['solar']
        demand_weather_data = results['demand_weather']
        offshore_wind_data = results['offshore_wind']
        flows_data = results['entsoe_flows']
        load_data = results['entsoe_load']
        generation_data = results['entsoe_generation']
        genmix_data = results['entsoe_genmix']
        hydro_data = results['entsoe_hydro']
        buurt_weather_data = results['buurt_weather']
        buurt_solar_data = results['buurt_solar']
        # Extracted here rather than with the rest of the late block below
        # because it takes part in the present-but-empty guard that follows.
        ned_data = results.get('ned')
        # Present-but-empty guard (#42, generalised from the buurt-only guard of
        # 2026-07-07 and again from Open-Meteo-only on 2026-09-10).
        # base.collect() builds its EnhancedDataSet regardless of _validate_data,
        # so a collector that traps its own sub-request errors returns an envelope
        # carrying NO DATA POINTS, which is *saved* and then hard-fails the
        # completeness gate (validate_completeness → CRITICAL on 0 points),
        # aborting the whole daily publish. Two production instances, both real:
        # run 30838120578 (2026-08-03) had every offshore Open-Meteo location time
        # out in one wave; run 34392331572 (2026-09-09) had all six NED.nl fetches
        # time out inside 50s, and ned_production alone cost the publish of 19
        # healthy feeds. Membership is PRESENT_EMPTY_GRACE_FEEDS, keyed on that
        # failure mode and not on the vendor.
        #
        # The two vendors do NOT produce the same empty envelope, which is why the
        # predicate lives in present_empty_feeds() and counts data points instead
        # of testing `not ds.data`: Open-Meteo collapses to `{}`, NED to
        # `{'solar': {}, ...}` — truthy, zero points. The first version of this
        # registration used truthiness and was dead on arrival.
        #
        # The grace is time-boxed. For the first UPSTREAM_EMPTY_ESCALATION_RUNS
        # consecutive runs a feed is coerced empty→None and routes through the
        # (non-blocking) missing-dataset path. After that the coercion stops and
        # the completeness gate fails the run loudly — a sustained outage must
        # not be laundered into silence, which is the whole point of #38's
        # counter for the price feeds. Streaks are read here and persisted with
        # the #38 ones further down.
        _grace_candidates = {
            'weather_forecast_multi_location': strategic_weather_data,
            'solar_forecast':                  solar_data,
            'demand_weather_forecast':         demand_weather_data,
            'offshore_wind':                   offshore_wind_data,
            'weather_forecast_buurt':          buurt_weather_data,
            'solar_forecast_buurt':            buurt_solar_data,
            'ned_production':                  ned_data,
        }
        present_empty_datasets = present_empty_feeds(_grace_candidates)
        _prior_streaks_early = {}
        _streak_path_early = os.path.join(output_path, "_upstream_empty_streak.json")
        if os.path.exists(_streak_path_early):
            try:
                with open(_streak_path_early) as f:
                    _prior_streaks_early = json.load(f)
            except (json.JSONDecodeError, OSError):
                _prior_streaks_early = {}
        # A feed already at the threshold has exhausted its grace: leave it
        # present-but-empty so the completeness gate fails on it this run.
        present_empty_past_grace = {
            name for name in present_empty_datasets
            if int(_prior_streaks_early.get(name, 0)) + 1 >= UPSTREAM_EMPTY_ESCALATION_RUNS
        }
        for _name in sorted(present_empty_datasets):
            _streak = int(_prior_streaks_early.get(_name, 0)) + 1
            if _name in present_empty_past_grace:
                logging.error(
                    f"{_name}: no data for {_streak} consecutive runs — grace "
                    f"exhausted, failing the run instead of treating as absent"
                )
            else:
                logging.warning(
                    f"{_name}: every sub-request returned no data (transient "
                    f"upstream timeout?) — treating as absent this run "
                    f"({_streak}/{UPSTREAM_EMPTY_ESCALATION_RUNS} before escalation)"
                )
        _coerce = present_empty_datasets - present_empty_past_grace
        # Coerce in the dict, then read every local back from it unconditionally.
        # The read-back is not decoration: a per-feed `if name in _coerce:` ladder
        # lets a registered feed silently keep its empty envelope when someone adds
        # the registry entry and forgets the branch, and that is the same silent
        # class as the predicate bug this guard shipped with on 2026-09-10.
        for _name in _coerce:
            _grace_candidates[_name] = None
        strategic_weather_data = _grace_candidates['weather_forecast_multi_location']
        solar_data             = _grace_candidates['solar_forecast']
        demand_weather_data    = _grace_candidates['demand_weather_forecast']
        offshore_wind_data     = _grace_candidates['offshore_wind']
        buurt_weather_data     = _grace_candidates['weather_forecast_buurt']
        buurt_solar_data       = _grace_candidates['solar_forecast_buurt']
        ned_data               = _grace_candidates['ned_production']
        buurt_aq_data = [results[f'buurt_aq_{i}'] for i in range(len(luchtmeetnet_buurt_collectors))]
        ned_forecast_data = results.get('ned_forecast')
        market_proxy_data = results.get('market_proxy')
        gie_storage_data = results.get('gie_storage')
        entsog_flows_data = results['entsog_flows']

        # --- Retry failed critical collectors ---
        # ENTSO-E price data is critical for Augur's forecast. If the API was
        # temporarily unavailable (503), a delayed retry often succeeds.
        # An *upstream gap* (UpstreamNoDataError → last_run_no_upstream_data)
        # is different: the source is healthy but simply has no data for the
        # window, so retrying the same window won't help. We skip retry rounds
        # for those and let the run continue with the fallback price sources.
        for retry_round in range(1, MAX_RETRY_ROUNDS + 1):
            failed_critical = []
            if entsoe_data is None and not entsoe_collector.last_run_no_upstream_data:
                failed_critical.append('entsoe_nl')
            if entsoe_de_data is None and not entsoe_collector_de.last_run_no_upstream_data:
                failed_critical.append('entsoe_de')

            if not failed_critical:
                break

            logging.warning(
                f"Critical datasets missing: {failed_critical}. "
                f"Retry round {retry_round}/{MAX_RETRY_ROUNDS} in {RETRY_DELAY_SECONDS}s..."
            )
            await asyncio.sleep(RETRY_DELAY_SECONDS)

            retry_tasks = {}
            if 'entsoe_nl' in failed_critical:
                retry_tasks['entsoe_nl'] = entsoe_collector.collect(
                    today, tomorrow, country_code=country_code
                )
            if 'entsoe_de' in failed_critical:
                retry_tasks['entsoe_de'] = entsoe_collector_de.collect(
                    today, tomorrow, country_code='DE_LU'
                )

            retry_results = await asyncio.gather(*retry_tasks.values())
            for key, result in zip(retry_tasks.keys(), retry_results):
                if result is not None:
                    logging.info(f"Retry succeeded for '{key}' on round {retry_round}")
                    if key == 'entsoe_nl':
                        entsoe_data = result
                    elif key == 'entsoe_de':
                        entsoe_de_data = result

        # Border capacity (#112): after every other ENTSO-E request, the price retries
        # included. Its 20 slow requests share their circuit breaker, so run with them they
        # could cost the run its prices. It has its own time budget and never raises.
        entsoe_capacity_collector = EntsoeCapacityCollector(api_key=entsoe_api_key)
        task_owners['entsoe_capacity'] = entsoe_capacity_collector
        capacity_data = await entsoe_capacity_collector.collect(today, today + timedelta(days=14))

        combined_data = CombinedDataSet()
        combined_data.add_dataset('entsoe', entsoe_data)
        combined_data.add_dataset('entsoe_de', entsoe_de_data)  # German day-ahead prices
        combined_data.add_dataset('energy_zero', energy_zero_data)
        combined_data.add_dataset('epex', epex_data)
        combined_data.add_dataset('elspot', elspot_data)
        if combined_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_energy_price_forecast.json")
            save_data_file(data=combined_data, file_path=full_path, handler=handler, encrypt=encryption)
            # if encryption:
            #     encrypted_data = handler.encrypt_and_sign(combined_data.to_dict())
            #     with open(full_path, 'w') as f:
            #         f.write(encrypted_data)
            # else:
            #     combined_data.write_to_json(full_path)
            shutil.copy(full_path, os.path.join(output_path, "energy_price_forecast.json"))
            de_points = len(entsoe_de_data.data) if entsoe_de_data else 0
            logging.info(f"Saved energy prices: NL + DE ({de_points} German price points)")

        # Save strategic multi-location weather forecast (used by augur dashboard
        # weather charts). Source switched from Google Weather to Open-Meteo on
        # 2026-06-05; same filename + schema-compatible field names so augur sees
        # no change beyond previously-dead charts populating.
        if strategic_weather_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_weather_forecast_multi_location.json")
            save_data_file(data=strategic_weather_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "weather_forecast_multi_location.json"))
            logging.info(f"Saved multi-location weather forecast (Open-Meteo) for {len(all_weather_locations)} strategic CWE+DK locations")

        if tennet_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_grid_imbalance.json")
            save_data_file(data=tennet_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "grid_imbalance.json"))
            logging.info(f"Saved TenneT grid imbalance data with {tennet_data.metadata.get('data_points', 0)} data points")

        # Wind forecast output - combines ENTSO-E generation forecasts with offshore wind weather data
        # This dedicated wind file is optimized for price prediction models
        wind_combined_data = CombinedDataSet()

        # Add ENTSO-E wind generation forecasts (MW by country)
        if entsoe_wind_data:
            wind_combined_data.add_dataset('entsoe_wind_generation', entsoe_wind_data)
            logging.info(f"Added ENTSO-E wind generation forecasts for {len(entsoe_wind_data.data)} countries")

        # Add Open-Meteo offshore wind data (actual offshore coordinates)
        # This provides wind speed at multiple heights (10m, 80m, 120m, 180m) plus air density
        if offshore_wind_data:
            wind_combined_data.add_dataset('offshore_wind', offshore_wind_data)
            logging.info(f"Added Open-Meteo offshore wind data for {len(offshore_wind_data.data)} offshore locations")

        # Save combined wind forecast
        if wind_combined_data.datasets:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_wind_forecast.json")
            save_data_file(data=wind_combined_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "wind_forecast.json"))
            logging.info(f"Saved combined wind forecast with {len(wind_combined_data.datasets)} data sources")

        # Save NED.nl energy production data (solar, wind onshore/offshore - NL actual + forecast)
        if ned_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_ned_production.json")
            save_data_file(data=ned_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "ned_production.json"))
            energy_types = ned_data.metadata.get('energy_types', [])
            logging.info(f"Saved NED.nl production data for {len(energy_types)} energy types: {energy_types}")

        # Save NED.nl forecasts over the full horizon (solar, wind, load); not recoverable later
        if ned_forecast_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_ned_forecast_extended.json")
            save_data_file(data=ned_forecast_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "ned_forecast_extended.json"))
            logging.info(f"Saved NED.nl extended forecast for {list(ned_forecast_data.data)}")

        # Save solar irradiance forecast for supply prediction
        if solar_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_solar_forecast.json")
            save_data_file(data=solar_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "solar_forecast.json"))
            logging.info(f"Saved solar irradiance forecast for {len(solar_locations)} locations")

        # Save demand weather forecast for demand prediction (heating/cooling)
        if demand_weather_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_demand_weather_forecast.json")
            save_data_file(data=demand_weather_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "demand_weather_forecast.json"))
            total_pop = sum(loc.get('population', 0) for loc in population_centers)
            logging.info(f"Saved demand weather forecast for {len(population_centers)} population centers ({total_pop:,} total population)")

        # Save buurt-level weather forecast (FyE B1 short-horizon use case).
        # 16-day horizon, ~17 fields per timestamp; not consumed by augur.
        if buurt_weather_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_weather_forecast_buurt.json")
            save_data_file(data=buurt_weather_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "weather_forecast_buurt.json"))
            logging.info(f"Saved buurt weather forecast for {len(buurt_locations)} neighbourhoods (FyE B1)")

        # Save buurt-level solar irradiance forecast (FyE B1 buurt-PV use case).
        # GHI/DNI/DHI per timestamp at Elsweide + Elderveld; 16-day horizon.
        if buurt_solar_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_solar_forecast_buurt.json")
            save_data_file(data=buurt_solar_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "solar_forecast_buurt.json"))
            logging.info(f"Saved buurt solar irradiance forecast for {len(buurt_locations)} neighbourhoods (FyE B1)")

        # Save buurt-level air quality (FyE B1 transdisciplinary signal).
        # Envelope shape pinned by `assemble_buurt_air_envelope` to match
        # weather_forecast_buurt.json / solar_forecast_buurt.json — see #17.
        buurt_air_combined = assemble_buurt_air_envelope(buurt_locations, buurt_aq_data)
        if buurt_air_combined is not None:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_air_quality_buurt.json")
            save_data_file(data=buurt_air_combined, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "air_quality_buurt.json"))
            logging.info(f"Saved buurt air quality (Luchtmeetnet) for {len(buurt_air_combined.data)} neighbourhoods (FyE B1)")

        # Save cross-border flows data (import/export between NL and neighbors)
        if flows_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_cross_border_flows.json")
            save_data_file(data=flows_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "cross_border_flows.json"))
            summary = flows_data.data.get('summary', {})
            logging.info(f"Saved cross-border flows for {len(summary.get('borders', []))} borders, avg net: {summary.get('avg_net_position', 0)} MW")

        # Save load forecast data (electricity demand predictions)
        if load_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_load_forecast.json")
            save_data_file(data=load_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "load_forecast.json"))
            logging.info(f"Saved load forecast for {len(load_data.data)} countries")

        # Save generation data (French nuclear availability)
        if generation_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_generation_forecast.json")
            save_data_file(data=generation_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "generation_forecast.json"))
            logging.info(f"Saved generation data for {len(generation_data.data)} countries (nuclear availability)")

        # Save Nordic hydro reservoir data (NO, SE - weekly cadence, ~2-3 week lag)
        if hydro_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_nordic_hydro.json")
            save_data_file(data=hydro_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "nordic_hydro.json"))
            zones = list(hydro_data.data.keys()) if hydro_data.data else []
            logging.info(f"Saved Nordic hydro reservoirs for {len(zones)} zones: {zones}")

        # Save border capacity (five NL borders, both directions, day-ahead and week-ahead)
        if capacity_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_border_capacity.json")
            save_data_file(data=capacity_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "border_capacity.json"))
            logging.info(f"Saved border capacity: {sum(len(s) for s in capacity_data.data.values())} of 20 series")

        # Save generation mix data (NL, DE, BE - all fuel types)
        if genmix_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_generation_mix.json")
            save_data_file(data=genmix_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "generation_mix.json"))
            countries = list(genmix_data.data.keys()) if genmix_data.data else []
            logging.info(f"Saved generation mix for {len(countries)} countries: {countries}")

        # Generate calendar features for the forecast period
        # Calendar features affect electricity demand (holidays, weekends, season)
        calendar_data = get_calendar_features_for_range(today, ten_days_ahead, hourly=True)
        upcoming_holidays = get_upcoming_holidays(days_ahead=30)

        calendar_dataset = EnhancedDataSet(
            metadata={
                'data_type': 'calendar_features',
                'source': 'Python holidays library',
                'description': 'Calendar features affecting electricity demand patterns',
                'countries': ['NL', 'DE', 'BE', 'FR'],
                'upcoming_holidays': upcoming_holidays,
                'start_time': today.isoformat(),
                'end_time': ten_days_ahead.isoformat(),
            },
            data=calendar_data
        )

        full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_calendar_features.json")
        save_data_file(data=calendar_dataset, file_path=full_path, handler=handler, encrypt=encryption)
        shutil.copy(full_path, os.path.join(output_path, "calendar_features.json"))
        logging.info(f"Saved calendar features for {len(calendar_data)} hours, {len(upcoming_holidays)} upcoming holidays")

        # Save market proxy data (carbon and gas prices)
        if market_proxy_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_market_proxies.json")
            save_data_file(data=market_proxy_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "market_proxies.json"))
            carbon_price = market_proxy_data.data.get('carbon', {}).get('price', 'N/A')
            gas_price = market_proxy_data.data.get('gas', {}).get('price', 'N/A')
            logging.info(f"Saved market proxies: carbon=${carbon_price}, gas=${gas_price}")

        # --- Accumulate market history time series ---
        market_history_dataset = None
        # Build a rolling 180-day time series of daily gas TTF and carbon EUA prices
        # so Augur's ML model can extract lag features and trends.
        market_history_file = os.path.join(output_path, "market_history.json")
        MARKET_HISTORY_DAYS = 180

        # Load existing accumulated history
        existing_history = {}
        if os.path.exists(market_history_file):
            try:
                raw = load_data_file(market_history_file, handler=handler)
                if isinstance(raw, dict):
                    existing_history = raw.get('data', raw)
            except Exception as e:
                logging.warning(f"Could not load existing market history: {e}")

        # Merge new data from today's market proxy collection
        if market_proxy_data:
            mp = market_proxy_data.data

            # Accumulate gas TTF history
            if 'gas_ttf' in mp:
                if 'gas_ttf' not in existing_history:
                    existing_history['gas_ttf'] = {'metadata': {}, 'data': {}}
                ttf = mp['gas_ttf']
                existing_history['gas_ttf']['metadata'] = {
                    'units': ttf.get('units', 'EUR/MWh'),
                    'source': ttf.get('source', 'yfinance'),
                    'ticker': ttf.get('ticker', 'TTF=F'),
                }
                # Merge history from yfinance (~30 days) into accumulated data
                if 'history' in ttf:
                    existing_history['gas_ttf']['data'].update(ttf['history'])
                # Also add today's price by date
                if ttf.get('date') and ttf.get('price'):
                    existing_history['gas_ttf']['data'][ttf['date']] = ttf['price']

            # Accumulate carbon EUA history
            if 'carbon' in mp:
                if 'carbon_eua' not in existing_history:
                    existing_history['carbon_eua'] = {'metadata': {}, 'data': {}}
                carbon = mp['carbon']
                # One series holds one instrument: another ticker starts it afresh (#111).
                if existing_history['carbon_eua']['metadata'].get('ticker') != carbon.get('ticker'):
                    existing_history['carbon_eua'] = {'metadata': {}, 'data': {}}
                existing_history['carbon_eua']['metadata'] = {
                    'units': carbon.get('units', 'USD/share'),
                    'source': carbon.get('source', 'Alpha Vantage'),
                    'ticker': carbon.get('ticker', 'KEUA'),
                }
                # Merge history if available
                if 'history' in carbon:
                    existing_history['carbon_eua']['data'].update(carbon['history'])
                # Add today's price
                if carbon.get('date') and carbon.get('price'):
                    existing_history['carbon_eua']['data'][carbon['date']] = carbon['price']

        # Trim each series to rolling window
        cutoff_date = (today - timedelta(days=MARKET_HISTORY_DAYS)).strftime('%Y-%m-%d')
        for series_key in ['gas_ttf', 'carbon_eua']:
            if series_key in existing_history and 'data' in existing_history[series_key]:
                existing_history[series_key]['data'] = {
                    d: v for d, v in sorted(existing_history[series_key]['data'].items())
                    if d >= cutoff_date
                }

        # Save accumulated history
        if existing_history and any(
            existing_history.get(k, {}).get('data') for k in ['gas_ttf', 'carbon_eua']
        ):
            market_history_dataset = EnhancedDataSet(
                metadata={
                    'data_type': 'market_history',
                    'source': 'Alpha Vantage / yfinance (accumulated)',
                    'description': 'Rolling daily time series of gas TTF and carbon EUA prices',
                    'rolling_window_days': MARKET_HISTORY_DAYS,
                    'start_time': today.isoformat(),
                    'end_time': today.isoformat(),
                },
                data=existing_history
            )
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_market_history.json")
            save_data_file(data=market_history_dataset, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, market_history_file)
            ttf_points = len(existing_history.get('gas_ttf', {}).get('data', {}))
            carbon_points = len(existing_history.get('carbon_eua', {}).get('data', {}))
            logging.info(f"Saved market history: TTF={ttf_points} days, carbon={carbon_points} days")

        # Save GIE gas storage data (fill levels, injection/withdrawal)
        if gie_storage_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_gas_storage.json")
            save_data_file(data=gie_storage_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "gas_storage.json"))
            # Get latest fill level for logging
            latest_fill = None
            if gie_storage_data.data:
                latest_ts = max(gie_storage_data.data.keys())
                latest_fill = gie_storage_data.data[latest_ts].get('fill_level_pct', 'N/A')
            logging.info(f"Saved gas storage data: {len(gie_storage_data.data)} days, latest fill level: {latest_fill}%")

        # Save ENTSOG gas flows data (entry/exit flows)
        if entsog_flows_data:
            full_path = os.path.join(output_path, f"{datetime.now().strftime('%y%m%d_%H%M%S')}_gas_flows.json")
            save_data_file(data=entsog_flows_data, file_path=full_path, handler=handler, encrypt=encryption)
            shutil.copy(full_path, os.path.join(output_path, "gas_flows.json"))
            # Get latest net flow for logging
            latest_net = None
            if entsog_flows_data.data:
                latest_ts = max(entsog_flows_data.data.keys())
                latest_net = entsog_flows_data.data[latest_ts].get('net_flow_gwh', 'N/A')
            logging.info(f"Saved gas flows data: {len(entsog_flows_data.data)} days, latest net flow: {latest_net} GWh")

        # --- Shape-drift sidecar (#27 Layer A) ---
        # Capture a structural fingerprint of every published feed BEFORE
        # encryption. CI step `scripts/detect_schema_drift.py` diffs this
        # sidecar against the previous commit's version and surfaces any
        # shape change that wasn't accompanied by a CURRENT_SCHEMA_VERSION
        # bump — preventing the silent failure mode behind PR #20 and #26.
        # Keys mirror the canonical filenames published to docs/.
        published_feeds: Dict[str, Any] = {}
        if combined_data and combined_data.datasets:
            published_feeds['energy_price_forecast.json'] = combined_data.to_dict()
        if wind_combined_data and wind_combined_data.datasets:
            published_feeds['wind_forecast.json'] = wind_combined_data.to_dict()
        if buurt_air_combined is not None:
            published_feeds['air_quality_buurt.json'] = buurt_air_combined.to_dict()
        # Single-dataset feeds: each is an EnhancedDataSet (or None if collection failed).
        for filename, ds in [
            ('weather_forecast_multi_location.json', strategic_weather_data),
            ('grid_imbalance.json',                  tennet_data),
            ('ned_production.json',                  ned_data),
            ('ned_forecast_extended.json',           ned_forecast_data),
            ('solar_forecast.json',                  solar_data),
            ('demand_weather_forecast.json',         demand_weather_data),
            ('weather_forecast_buurt.json',          buurt_weather_data),
            ('solar_forecast_buurt.json',            buurt_solar_data),
            ('cross_border_flows.json',              flows_data),
            ('load_forecast.json',                   load_data),
            ('generation_forecast.json',             generation_data),
            ('generation_mix.json',                  genmix_data),
            ('nordic_hydro.json',                    hydro_data),
            ('border_capacity.json',                 capacity_data),
            ('calendar_features.json',               calendar_dataset),
            ('market_proxies.json',                  market_proxy_data),
            ('market_history.json',                  market_history_dataset),
            ('gas_storage.json',                     gie_storage_data),
            ('gas_flows.json',                       entsog_flows_data),
        ]:
            if ds is not None:
                published_feeds[filename] = ds.to_dict()

        sidecar = signatures_for_published_feeds(
            published_feeds, schema_version=CURRENT_SCHEMA_VERSION
        )
        # #51: the span (time-extent) record, computed from the SAME payloads
        # in the same pass. A shape signature cannot see span — 96 records and
        # 192 records hash identically — which is how `load_forecast` shipped
        # half its horizon for four publishes with every gate green. Per-member
        # day counts, because that outage hit NL and DE_LU unevenly and any
        # per-feed roll-up would have hidden the short zone behind the healthy
        # one. See utils/span_signature.py for why days and not points.
        spans = spans_for_published_feeds(published_feeds)
        sidecar_path = os.path.join(output_path, "_shape_signatures.json")
        with open(sidecar_path, 'w') as f:
            json.dump(sidecar, f, indent=2)
        logging.info(
            f"Shape-signature sidecar written: {len(sidecar['feeds'])} feeds, "
            f"schema_version={CURRENT_SCHEMA_VERSION} → {sidecar_path}"
        )

        # #43: the learning record. The sidecar above is the drift tripwire's
        # BASELINE and must only advance on a passing run; this is the HISTORY
        # the volatility classifier learns from and must record every run,
        # including ones the tripwire fails. Keeping both roles in one file
        # meant a failing run taught the classifier nothing, so a transient that
        # tripped the gate would trip it again forever.
        observations_path = os.path.join(output_path, OBSERVATIONS_FILENAME)
        # Evaluate spans BEFORE appending this run's record, so a first-ever
        # short span cannot supply its own evidence and normalise itself. Same
        # trap `volatile_feeds_from_observations` documents, where it was
        # reproduced turning a genuine first break into a warning.
        span_result = {'members_checked': 0, 'members_with_expectation': 0,
                       'shortfalls': []}
        try:
            span_result = evaluate_spans(spans, observations_path)
        except Exception as e:  # noqa: BLE001 — diagnostics must never fail a run
            logging.warning(f"Span evaluation failed (non-fatal): {e}")
        span_shortfall_list = span_result.get('shortfalls', [])

        try:
            append_shape_observation(observations_path, sidecar, spans=spans)
            logging.info(
                f"Shape observation appended ({len(spans)} feeds with spans) "
                f"→ {observations_path}"
            )
        except OSError as e:
            # Never fail a collection over the learning record.
            logging.warning(f"Could not append shape observation: {e}")

        # Surface span shortfalls to the operator log and to the committed
        # quality report. Deliberately NOT a gate: the drift tripwire's only
        # response to a problem is withholding every feed, and a second
        # blocking gate on top would cost more availability than the detection
        # is worth (measured 2026-09-04, see memory/gotcha-log.md). The alert
        # job raises a tracking issue from the CI reporter instead.
        if span_shortfall_list:
            logging.warning(f"SPAN SHORTFALL: {describe_shortfalls(span_shortfall_list)}")
        else:
            # The DENOMINATOR, not just the verdict. On the first run after the
            # span check shipped, the CI reporter said "every member carries its
            # usual number of days" while ZERO members had enough history to be
            # judged — a clean result that could not be told apart from
            # "nothing was verifiable". Log which it is.
            logging.info(
                f"Span check: {span_result.get('members_with_expectation', 0)} of "
                f"{span_result.get('members_checked', 0)} members have "
                f">={span_result.get('min_observations', '?')} prior observations "
                "and were judged; no shortfalls"
            )
        span_report_path = os.path.join(output_path, "_span_shortfalls.json")
        try:
            with open(span_report_path, 'w') as f:
                json.dump(span_result, f, indent=2)
        except OSError as e:
            logging.warning(f"Could not write span shortfall report: {e}")

        # --- Data Quality Report ---
        # Run FMEA-based quality checks on all collected datasets
        quality_datasets = {
            'entsoe': entsoe_data,
            'entsoe_de': entsoe_de_data,
            'energy_zero': energy_zero_data,
            'epex': epex_data,
            'elspot': elspot_data,
            'weather_forecast_multi_location': strategic_weather_data,
            'weather_forecast_buurt': buurt_weather_data,
            'solar_forecast_buurt': buurt_solar_data,
            'air_quality_buurt': buurt_air_combined,  # None when no buurt locations collected; see #17
            'grid_imbalance': tennet_data,
            'wind_forecast': entsoe_wind_data,
            'solar_forecast': solar_data,
            'demand_weather_forecast': demand_weather_data,
            'offshore_wind': offshore_wind_data,
            'cross_border_flows': flows_data,
            'load_forecast': load_data,
            'generation_forecast': generation_data,
            'generation_mix': genmix_data,
            'nordic_hydro': hydro_data,
            'border_capacity': capacity_data,
            'ned_production': ned_data,
            'ned_forecast_extended': ned_forecast_data,
            'market_proxies': market_proxy_data,
            'market_history': market_history_dataset,
            'gas_storage': gie_storage_data,
            'gas_flows': entsog_flows_data,
        }
        # Datasets absent because ENTSO-E published no data (upstream gap),
        # not because the collector failed. These are downgraded from
        # 'critical' to 'warning' in the quality report and do not fail the
        # run — the fallback day-ahead price sources (EnergyZero/EPEX/Elspot)
        # cover NL prices, and every other feed still publishes.
        # (2026-06-30 ENTSO-E NL+DE day-ahead outage.)
        upstream_empty_datasets = set()
        if entsoe_data is None and entsoe_collector.last_run_no_upstream_data:
            upstream_empty_datasets.add('entsoe')
        if entsoe_de_data is None and entsoe_collector_de.last_run_no_upstream_data:
            upstream_empty_datasets.add('entsoe_de')
        if capacity_data is None and entsoe_capacity_collector.last_run_no_upstream_data:
            upstream_empty_datasets.add('border_capacity')   # names the reason in the report

        # Consecutive-upstream-empty escalation: a benign 1-day gap must not
        # degrade silently forever. Track the streak per critical price feed in
        # a committed sidecar (like _shape_signatures.json), and once a feed has
        # had no upstream data for UPSTREAM_EMPTY_ESCALATION_RUNS consecutive
        # runs, escalate it back to a hard failure (loud CI alert) instead of a
        # warning — a multi-day ENTSO-E outage is worth failing on.
        streak_path = os.path.join(output_path, "_upstream_empty_streak.json")
        prior_streaks = {}
        if os.path.exists(streak_path):
            try:
                with open(streak_path) as f:
                    prior_streaks = json.load(f)
            except (json.JSONDecodeError, OSError):
                prior_streaks = {}
        streaks = update_upstream_empty_streaks(
            prior_streaks, upstream_empty_datasets, CRITICAL_DATASETS
        )
        # #42: the present-but-empty counters share this sidecar. Keys
        # are dataset names and do not collide with the #38 price-feed keys. The
        # decision they drive (coerce vs let it fail) was already taken above
        # using the prior values; this only advances them.
        streaks.update(update_upstream_empty_streaks(
            prior_streaks, present_empty_datasets, PRESENT_EMPTY_GRACE_FEEDS
        ))
        with open(streak_path, 'w') as f:
            json.dump(streaks, f, indent=2)
        escalated = escalated_upstream_feeds(streaks)
        if escalated:
            logging.error(
                f"Upstream-empty streak escalation: {sorted(escalated)} have had "
                f"no upstream data for >= {UPSTREAM_EMPTY_ESCALATION_RUNS} "
                f"consecutive runs — escalating from warning to hard failure."
            )

        # Feeds still within the grace window are downgraded to 'warning' in the
        # quality report; escalated feeds keep their full severity (and fail the
        # run below), so a sustained gap is not laundered into a warning.
        report_upstream_empty = upstream_empty_datasets - escalated
        # The last run of an earlier day, for the repeated-days check. Optional: without
        # it that check sees only the days inside each feed.
        try:
            previous_run = load_run(output_path, latest_run_before(output_path, today), handler)
        except Exception as e:
            logging.warning(f"Could not load the previous run: {type(e).__name__}")
            previous_run = {}
        quality_report = validate_pipeline(
            quality_datasets, upstream_empty=report_upstream_empty, previous=previous_run
        )
        report_dict = quality_report.to_dict()
        # Why each failed collector failed (HTTP status + scrubbed body), keyed
        # by task name. Read now, after the ENTSO-E retry rounds: last_error is
        # cleared by every collect(), so a recovered collector drops out.
        report_dict['collector_errors'] = {
            key: owner.last_error for key, owner in task_owners.items()
            if getattr(owner, 'last_error', None)
        }

        # Persistent issues, every feed: count consecutive runs per recurring
        # warning-or-worse issue in a committed sidecar, and list the ones at
        # PERSISTENT_ISSUE_RUNS or more in the report (run_collection.sh mails
        # them). Never blocks, and a sidecar fault must not cost the publish.
        issue_streak_path = os.path.join(output_path, "_issue_streak.json")
        try:
            with open(issue_streak_path) as f:
                prior_issue_streaks = json.load(f)
        except (OSError, ValueError):  # ValueError: bad JSON or bad UTF-8
            prior_issue_streaks = {}
        issue_streaks = update_issue_streaks(
            prior_issue_streaks, issue_keys(report_dict), today.strftime('%Y-%m-%d')
        )
        try:
            with open(issue_streak_path, 'w') as f:
                json.dump(issue_streaks, f, indent=2)
        except OSError as e:
            logging.warning(f"Could not write issue streak sidecar: {e}")
        report_dict['persistent_issues'] = persistent_issues(issue_streaks)
        for hit in report_dict['persistent_issues']:
            logging.warning(
                f"Persistent issue: {hit['key']} for {hit['runs']} consecutive runs "
                f"(since {hit['first_seen']}; threshold {PERSISTENT_ISSUE_RUNS})"
            )

        quality_report_path = os.path.join(output_path, "data_quality_report.json")
        report_text = redact_known_secrets(
            json.dumps(quality_report_payload(report_dict, today), indent=2), config
        )
        with open(quality_report_path, 'w') as f:
            f.write(report_text)
        logging.info(f"Data quality report: status={quality_report.status}, "
                     f"issues={quality_report.total_issues}, "
                     f"saved to {quality_report_path}")

        # --- Final validation: fail the workflow if critical data is still missing ---
        # Distinguish a genuine collector/API failure (fail the run) from an
        # upstream data gap (source healthy, no data yet — publish the healthy
        # feeds and let Augur fall back to the other price sources).
        missing_critical = [
            name for name in CRITICAL_DATASETS
            if quality_datasets.get(name) is None
        ]
        # An upstream gap only stays benign while within the grace window;
        # once escalated it joins missing_failed and fails the run.
        missing_upstream = [
            n for n in missing_critical
            if n in upstream_empty_datasets and n not in escalated
        ]
        missing_failed = [
            n for n in missing_critical
            if n not in upstream_empty_datasets or n in escalated
        ]

        if missing_upstream:
            logging.warning(
                f"Critical dataset(s) {missing_upstream} absent because ENTSO-E "
                f"published no data for the window (upstream gap, not a failure). "
                f"Publishing available feeds; NL day-ahead falls back to "
                f"EnergyZero/EPEX/Elspot where present."
            )

        # Shared per-host breakers (#52). Only speaks up when one actually
        # opened, so a healthy run stays quiet. Without this the only witness
        # to a suppressed host is a scatter of per-sub-request warnings.
        for host, breaker in all_breakers().items():
            snapshot = breaker.snapshot()
            if snapshot["open_events"]:
                logging.warning(
                    f"Shared host breaker for {host} opened "
                    f"{snapshot['open_events']}x and suppressed "
                    f"{snapshot['suppressed_requests']} sub-requests "
                    f"(still open at exit: {snapshot['open']}). Zones missing "
                    "from feeds on this host may be suppressed rather than "
                    "failed — check the host before attributing this to a "
                    "collector defect, and check the collectors before "
                    "attributing it to the host."
                )

        if missing_failed:
            logging.error(
                f"CRITICAL DATA MISSING after {MAX_RETRY_ROUNDS} retry rounds: "
                f"{missing_failed}. Downstream forecasts (Augur) will be degraded."
            )
            raise SystemExit(1)

    except SystemExit:
        raise  # Let the exit code propagate
    except Exception as e:
        logging.error(e)
        # Exiting 0 here let a crashed run publish the previous run's files.
        raise SystemExit(1) from e

if __name__ == "__main__":
    # Set appropriate event loop policy for Windows
    if platform.system() == 'Windows':
        asyncio.set_event_loop_policy(asyncio.WindowsSelectorEventLoopPolicy())        

    asyncio.run(main())