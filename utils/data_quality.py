"""
Data Quality Validation Framework
---------------------------------
Systematic data quality checks for the energyDataHub pipeline. Which failure
modes they cover, and which checks to build next, is the living FMEA in
memory/fmea.md (since 2026-12-12; this docstring claimed an FMEA basis and a
cross-source check before either existed).

1. Value range violations (e.g., negative wind speed, extreme prices)
2. Completeness checks (expected vs actual data points)
3. Staleness detection (data older than expected)
4. Schema consistency (expected fields present)
5. Persistent issues: any warning-or-worse issue recurring 3 slots is listed
   and mailed (never blocking)

File: utils/data_quality.py
Created: 2026-03-09
Author: Energy Data Hub Project
"""

import logging
from collections import Counter
from itertools import product
from dataclasses import dataclass, field, asdict
from datetime import datetime, timedelta
from enum import Enum
from math import isfinite
from typing import Dict, Any, List, Optional

from utils.data_types import EnhancedDataSet, CombinedDataSet

logger = logging.getLogger(__name__)


class Severity(Enum):
    """Severity of a quality issue."""
    INFO = "info"           # Informational, no action needed
    WARNING = "warning"     # Degraded quality, data still usable
    ERROR = "error"         # Significant issue, data may be unreliable
    CRITICAL = "critical"   # Data should not be used


@dataclass
class QualityIssue:
    """A single data quality issue found during validation."""
    check_name: str
    severity: Severity
    message: str
    details: Optional[Dict[str, Any]] = None

    def to_dict(self) -> Dict[str, Any]:
        result = {
            'check_name': self.check_name,
            'severity': self.severity.value,
            'message': self.message,
        }
        if self.details:
            result['details'] = self.details
        return result


@dataclass
class DatasetQualityReport:
    """Quality report for a single dataset."""
    dataset_name: str
    data_type: str
    source: str
    data_points: int
    issues: List[QualityIssue] = field(default_factory=list)
    checks_passed: int = 0
    checks_failed: int = 0

    @property
    def status(self) -> str:
        max_severity = Severity.INFO
        for issue in self.issues:
            if issue.severity == Severity.CRITICAL:
                return "critical"
            if issue.severity == Severity.ERROR:
                max_severity = Severity.ERROR
            elif issue.severity == Severity.WARNING and max_severity != Severity.ERROR:
                max_severity = Severity.WARNING
        return max_severity.value

    def to_dict(self) -> Dict[str, Any]:
        return {
            'dataset_name': self.dataset_name,
            'data_type': self.data_type,
            'source': self.source,
            'status': self.status,
            'data_points': self.data_points,
            'checks_passed': self.checks_passed,
            'checks_failed': self.checks_failed,
            'issues': [i.to_dict() for i in self.issues],
        }


@dataclass
class PipelineQualityReport:
    """Quality report for the entire pipeline run."""
    timestamp: str
    dataset_reports: List[DatasetQualityReport] = field(default_factory=list)
    missing_datasets: List[str] = field(default_factory=list)
    # Subset of missing_datasets whose absence is an upstream data gap (the
    # source responded OK but published nothing), not a collector failure.
    # A critical dataset that is merely upstream-empty is downgraded to a
    # 'warning' contribution so a temporary source outage doesn't block
    # publishing the healthy feeds. See collectors.base.UpstreamNoDataError.
    upstream_empty_datasets: List[str] = field(default_factory=list)

    @property
    def status(self) -> str:
        statuses = [r.status for r in self.dataset_reports]
        # Per-name severity contribution from missing datasets — single
        # registry consulted instead of three parallel lists (tier-2
        # reviewer finding on 7c0de64). An upstream-empty critical dataset
        # contributes only a 'warning' (source healthy, no data yet).
        _upstream_empty = set(self.upstream_empty_datasets)
        missing_severities = set()
        for name in self.missing_datasets:
            sev = DATASET_MISSING_SEVERITY.get(name, 'info')
            if name in _upstream_empty and sev == 'critical':
                sev = 'warning'
            missing_severities.add(sev)

        # Worst-case wins ladder: critical > error > warning > info.
        if 'critical' in missing_severities or "critical" in statuses:
            return "critical"
        if "error" in statuses:
            return "error"
        if 'warning' in missing_severities or "warning" in statuses:
            return "warning"
        return "info"

    @property
    def total_issues(self) -> int:
        return sum(len(r.issues) for r in self.dataset_reports)

    def to_dict(self) -> Dict[str, Any]:
        return {
            'timestamp': self.timestamp,
            'overall_status': self.status,
            'total_issues': self.total_issues,
            'datasets_collected': len(self.dataset_reports),
            'datasets_missing': self.missing_datasets,
            'datasets_upstream_empty': self.upstream_empty_datasets,
            'dataset_reports': [r.to_dict() for r in self.dataset_reports],
        }


# --- Value range definitions per data type ---
# These are physically reasonable bounds, not statistical outliers.
# Exceeding these means something is fundamentally wrong with the data.

VALUE_RANGES = {
    'energy_price': {
        'min': -500.0,    # Negative prices happen (oversupply), but not below -500 EUR/MWh
        'max': 10000.0,   # 10,000 EUR/MWh is extreme but has occurred in crises
        'unit': 'EUR/MWh',
    },
    'wind_speed': {
        'min': 0.0,
        'max': 75.0,      # Hurricane force ~65 m/s, turbines cut out ~25 m/s
        'unit': 'm/s',
    },
    'wind_direction': {
        'min': 0.0,
        'max': 360.0,
        'unit': 'degrees',
    },
    'temperature': {
        'min': -50.0,     # Extreme cold in NW Europe
        'max': 50.0,      # Extreme heat
        'unit': '°C',
    },
    'solar_irradiance': {
        'min': 0.0,
        'max': 1400.0,    # Solar constant ~1361 W/m², ground max ~1200 W/m²
        'unit': 'W/m²',
    },
    'load_mw': {
        'min': 0.0,
        'max': 100000.0,  # NL peak ~18 GW, DE peak ~80 GW
        'unit': 'MW',
    },
    'generation_mw': {
        'min': 0.0,
        'max': 100000.0,
        'unit': 'MW',
    },
    'flow_mw': {
        'min': -15000.0,  # Cross-border flows can be negative (export)
        'max': 15000.0,
        'unit': 'MW',
    },
}

# Per-field ranges for weather data (nested dict with multiple fields)
# Used instead of a single blanket range when data_type is 'weather'
WEATHER_FIELD_RANGES = {
    # Temperature fields (°C)
    'temp': (-50.0, 50.0),
    'temperature': (-50.0, 50.0),
    'main_temp': (-50.0, 50.0),
    'main_feels_like': (-60.0, 60.0),
    'main_temp_min': (-50.0, 50.0),
    'main_temp_max': (-50.0, 50.0),
    'main_temp_kf': (-20.0, 20.0),
    'apparent_temperature': (-60.0, 60.0),
    'temperature_2m': (-50.0, 50.0),
    # Pressure fields (hPa)
    'main_pressure': (850.0, 1100.0),
    'pressure': (850.0, 1100.0),
    'main_sea_level': (850.0, 1100.0),
    'main_grnd_level': (700.0, 1100.0),
    'luchtd': (850.0, 1100.0),
    'pressure_msl': (850.0, 1100.0),
    # Pressure in other units
    'luchtdmmhg': (630.0, 830.0),
    'luchtdinhg': (25.0, 33.0),
    # Humidity fields (%)
    'main_humidity': (0.0, 100.0),
    'rv': (0.0, 100.0),
    'humidity': (0.0, 100.0),
    'relative_humidity_2m': (0.0, 100.0),
    # Wind fields
    'wind_speed': (0.0, 75.0),
    'wind_gust': (0.0, 100.0),
    'wind_gusts_10m': (0.0, 100.0),
    'wind_deg': (0.0, 360.0),
    'wind_direction': (0.0, 360.0),
    'winds': (0.0, 12.0),        # Beaufort scale
    'windb': (0.0, 12.0),
    'windknp': (0.0, 200.0),     # Knots
    'windkmh': (0.0, 400.0),     # km/h
    'windr': (0.0, 360.0),       # Wind direction degrees
    'wind_speed_10m': (0.0, 75.0),
    'wind_speed_80m': (0.0, 100.0),
    'wind_speed_120m': (0.0, 120.0),
    'wind_speed_180m': (0.0, 130.0),
    'wind_direction_10m': (0.0, 360.0),
    'wind_direction_80m': (0.0, 360.0),
    'wind_direction_120m': (0.0, 360.0),
    'wind_direction_180m': (0.0, 360.0),
    # Visibility (meters)
    'vis': (0.0, 100000.0),
    'visibility': (0.0, 100000.0),
    # Precipitation (mm)
    'neersl': (0.0, 500.0),
    'precipitation': (0.0, 500.0),
    # Cloud cover (%)
    'clouds_all': (0.0, 100.0),
    'hw': (0.0, 100.0),          # High clouds
    'mw': (0.0, 100.0),          # Mid clouds
    'lw': (0.0, 100.0),          # Low clouds
    'tw': (0.0, 100.0),          # Total clouds
    'cloud_cover': (0.0, 100.0),
    # Solar radiation (W/m²)
    'gr': (0.0, 1400.0),
    'gr_w': (0.0, 1400.0),
    'shortwave_radiation': (0.0, 1400.0),
    'direct_radiation': (0.0, 1400.0),
    'diffuse_radiation': (0.0, 800.0),
    'direct_normal_irradiance': (0.0, 1400.0),
    'global_tilted_irradiance': (0.0, 1400.0),
    # CAPE (J/kg)
    'cape': (0.0, 6000.0),
    # Snow
    'snd': (0.0, 300.0),         # Snow depth (cm)
    'snv': (0.0, 100.0),         # Snow coverage (%)
    # Air density (kg/m³)
    'air_density': (0.5, 2.0),
    # HDD/CDD (degree days)
    'hdd': (0.0, 50.0),
    'cdd': (0.0, 40.0),
}

# Per-field ranges for GIE gas-storage data. The collector publishes a nested
# dict per timestamp mixing percent and energy fields; a single 0-100% range
# (the prior behaviour) false-flags every TWh/GWh value daily (issue #24).
# Bounds derived from 133 observed NL files (1062 records, Jan-May 2026):
#   gas_in_storage_twh observed 6-56 TWh (NL is country_code='NL' per
#     data_fetcher.py:545 — NOT EU aggregate). 200 TWh ceiling = 3.5x peak.
#   working_gas_volume_twh ~144 TWh (fixed NL infrastructure capacity).
#   injection peak ~422 GWh/day; withdrawal peak ~1287 GWh/day (Jan 2026 cold).
#   net_change is asymmetric: winter withdrawal dominates so lower bound is wider.
# If country_code is ever switched to EU aggregate, all bounds need to be
# re-derived — EU working capacity is ~1100 TWh and peak withdrawal can
# exceed 10,000 GWh/day.
GAS_STORAGE_FIELD_RANGES = {
    'fill_level_pct':         (0.0,    100.0),
    'gas_in_storage_twh':     (0.0,    200.0),
    'working_gas_volume_twh': (0.0,    200.0),
    'injection_gwh':          (0.0,   1500.0),
    'withdrawal_gwh':         (0.0,   3000.0),
    'net_change_gwh':         (-3000.0, 1500.0),
}

# Per-field ranges for ENTSO-E A72 Nordic hydro reservoirs (#3 security review).
# Without this entry the pipeline range check silently no-ops on hydro_reservoir,
# leaving only the collector's in-band bounds — which a plausible-value MITM
# (e.g. flipping NO from 8.4e7 to 8.4e6, a credible 10x drawdown) would defeat.
# Upper bound matches the collector's _validate_data ceiling of 1.2e8 MWh.
HYDRO_RESERVOIR_FIELD_RANGES = {
    'reservoir_mwh': (0.0, 1.2e8),
}

# Per-field ranges for OpenMeteo solar feeds (#28). The collector emits
# 3-letter aliases (ghi/dni/dhi/direct) plus cloud_cover — NOT the
# OpenMeteo source names that WEATHER_FIELD_RANGES carries. The prior
# blanket [0, 1400] route via `solar_irradiance` fired on every
# dawn/dusk numerical-noise negative (DHI observed as low as -266 W/m²
# from Open-Meteo). Bounds derived from 107 solar_forecast + 8
# solar_forecast_buurt files Mar-Jun 2026 (215k records):
#   ghi   observed [-1, 912];    bound [-10, 1400]  (physical ceiling)
#   dni   observed [0, 933];     bound [0, 1400]    (always non-negative)
#   dhi   observed [-266, 683];  bound [-300, 800]  (dawn artifact + 1.2x)
#   direct observed [-1, 785];   bound [-10, 1200]
#   cloud_cover observed [0,100]; bound [0, 100]    (% bounded)
SOLAR_FIELD_RANGES = {
    'ghi':         (-10.0, 1400.0),
    'dni':         (   0.0, 1400.0),
    'dhi':         (-300.0,  800.0),
    'direct':      ( -10.0, 1200.0),
    'cloud_cover': (   0.0,  100.0),
}

# Per-field ranges for ENTSO-E load forecast feeds (#28). The collector
# emits load_forecast + load_actual + forecast_error per timestamp per
# country. The prior blanket [0, 100000] route via `load_mw` fired on
# every signed forecast_error (observed -6779 to +18914 MW) which is
# legitimately negative when the forecast over-predicted demand.
# Bounds derived from 104 files Mar-Jun 2026 (65k records):
#   load_forecast  observed [5163, 70295];   bound [0, 100000] (NL+DE peak ~75 GW)
#   load_actual    observed [0,    71296];   bound [0, 100000]
#   forecast_error observed [-6779, 18914];  bound [-20000, 25000]
#
# forecast_error asymmetry (opus L5): -20000/-6779 = 2.95x, +25000/+18914 = 1.32x.
# The asymmetric headroom is intentional, not a derivation artefact:
# we observed only Mar-Jun 2026 — winter peak demand months
# (Dec/Jan/Feb) push positive forecast_error higher because cold-snap
# heating spikes are routinely under-predicted, while over-prediction
# (negative error) is less seasonal. Tightening the positive bound to
# match the negative would risk dawn-cold-snap false positives next
# winter. Re-derive after a full winter cycle if either bound feels off.
LOAD_FIELD_RANGES = {
    'load_forecast':  (    0.0, 100000.0),
    'load_actual':    (    0.0, 100000.0),
    'forecast_error': (-20000.0,  25000.0),
}

# Per-field ranges for TenneT grid_imbalance. Its blanket 'energy_price'
# route held balance_delta, a power in MW (IGCC in - out), to EUR/MWh
# bounds: 69 of the 208 history files with real balance_delta (2025-11-17
# to 2026-05-07) went below -500, and the first real values after the
# synthesised months (2026-12-13, -547 MW) raised a false value_range.
# Over the 399 history files: balance_delta observed [-937, 1186] MW, bound
# [-2500, 2500] (about 2x). imbalance_price: 15 of the 399 files broke the
# old [-500, 10000] on real spikes (observed [-3895, 15000]; +15000 looks
# like a cap), so it widens to +-15000 (Jeroen, 2026-12-14). A x1000 unit
# error or a corrupt value is still caught; a x10 or x100 error, or a sign
# flip, now passes (accepted).
GRID_IMBALANCE_FIELD_RANGES = {
    'imbalance_price': (-15000.0, 15000.0),
    'balance_delta':   (-2500.0, 2500.0),
}

# data_type → per-field range registry. When a data_type is registered here,
# `validate_value_ranges` walks each nested-dict sub-key against its own
# range instead of applying a single blanket range. Same pattern weather
# has used since 2026-03; gas_storage joins it via issue #24; hydro_reservoir
# joins it via #3 security review; solar + load join it via #28.
# The feeds below had no value check until 2026-12-28. Bounds: observed extremes over
# the published files of 2026 with room to spare; they catch unit errors, not odd days.
# NED (kW, kWh). Largest seen in 2026: 20.3 GW (solar, July). co2_kg is always 0 in
# this feed, so it has no bound. utilization is a fraction, but NED reports up to 2.65
# for offshore and 1.33 for onshore wind (over 100 runs in 2026 were above 1.1): its quirk, not a fault here.
NED_FIELD_RANGES = {
    'capacity_kw':     (0.0, 40_000_000.0),
    'volume_kwh':      (0.0, 40_000_000.0),   # hourly values; quarter hours are 1/4
    'utilization_pct': (0.0, 3.0),
}
AIR_FIELD_RANGES = {   # ug/m3; slightly negative is normal for these instruments
    'NO': (-10.0, 1000.0), 'NO2': (-10.0, 1000.0), 'O3': (-10.0, 500.0),
    'PM10': (-10.0, 1000.0), 'PM25': (-10.0, 1000.0), 'AQI': (0.0, 12.0),
}
MARKET_FIELD_RANGES = {   # 'price' = snapshot of any commodity; the others = history series
    'price': (0.5, 500.0), 'gas_ttf': (0.5, 500.0), 'carbon_eua': (0.5, 500.0),
}
# Dutch grid per day; 1,250 to 2,560 seen in 2026. Same limit as `gas_balance` in collectors/entsog_flows.py.
GAS_FLOW_FIELD_RANGES = {
    'entry_total_gwh': (0.0, 5_000.0),
    'exit_total_gwh':  (0.0, 5_000.0),
}

# MW per direction. Day-ahead maxima, 2026-01-02 to 12-30: NL to DE_LU 7561, DE_LU to NL 4958,
# NL to BE 4916, BE to NL 6101, GB 1083, DK_1 700, NO_2 640 (both ways).
BORDER_CAPACITY_RANGES = {
    f'{a}_to_{b}': (0.0, limit)
    for z, limit in {'DE_LU': 10_000.0, 'BE': 8_000.0, 'GB': 1_250.0, 'DK_1': 800.0, 'NO_2': 800.0}.items()
    for a, b in (('NL', z), (z, 'NL'))
}

FIELD_RANGES_BY_TYPE = {
    'border_capacity': BORDER_CAPACITY_RANGES,
    'energy_production': NED_FIELD_RANGES,
    'energy_forecast': NED_FIELD_RANGES,
    'air': AIR_FIELD_RANGES,
    'market': MARKET_FIELD_RANGES,
    'gas_flows': GAS_FLOW_FIELD_RANGES,
    'weather': WEATHER_FIELD_RANGES,
    'gas_storage': GAS_STORAGE_FIELD_RANGES,
    'hydro_reservoir': HYDRO_RESERVOIR_FIELD_RANGES,
    'solar': SOLAR_FIELD_RANGES,
    'load': LOAD_FIELD_RANGES,
    'grid_imbalance': GRID_IMBALANCE_FIELD_RANGES,
}

# Expected minimum data points per dataset/source for a standard daily collection.
# Keys can be dataset names (from pipeline) or source-specific collector names.
EXPECTED_MIN_POINTS = {
    # Per-source minimums (inside CombinedDataSet files)
    'entsoe': 24,                    # 24h hourly or 96 at 15-min (both OK)
    'entsoe_de': 24,                 # German prices, same as NL
    'energy_zero': 24,               # 24-48h of hourly prices
    'epex': 23,                      # EPEX returns 23 prices (trading window offset)
    'elspot': 19,                    # Nord Pool NL zone: 48 for D and D+1, 19-24 for one day
    # Pipeline-level file names
    'weather_forecast_multi_location': 24,
    'wind_forecast': 24,
    'solar_forecast': 24,
    'demand_weather_forecast': 24,
    'grid_imbalance': 48,            # 15-min resolution = 96 per day, but partial is OK
    'cross_border_flows': 12,
    'load_forecast': 24,
    'generation_forecast': 24,
    'calendar_features': 24,
    'market_proxies': 1,             # Daily values
    'gas_storage': 1,                # Daily values
    'gas_flows': 1,                  # Daily values
    'ned_production': 24,
    'ned_forecast_extended': 480,    # 4 series x 5 days; NED serves ~700
    'border_capacity': 240,          # half the day-ahead hours: 10 directions x 48
    # Nordic hydro (#3): weekly cadence × 2 zones (NO/SE) over a 12-week
    # window yields ~20 points after the 2-3 week publication lag. 12 = 6
    # fresh weeks × 2 zones — flags total collection collapse. The
    # per-zone completeness signal (#29) lives inside
    # EntsoeHydroCollector._validate_data and surfaces a half-dark zone
    # (e.g. NO=10 SE=2 = 12 aggregate, passes here) via
    # `collector_quality_issues`, so this aggregate floor stays additive.
    'nordic_hydro': 12,
    # Old collector names (for backtest compatibility)
    'OpenWeather': 8,                # OpenWeather free tier: limited forecast points
    'MeteoServer': 24,
}

# Severity when each dataset is absent from the pipeline. Single source of
# truth — what was previously three parallel registries (REQUIRED_DATASETS /
# EXPECTED_DATASETS / WARNING_IF_MISSING_DATASETS) with overlapping membership
# and implicit precedence is now one dict. Reviewer tier-2 finding on 7c0de64.
#
#   'critical' — pipeline status promotes to 'critical' if this dataset is
#                missing. Downstream forecasts (Augur) materially degrade.
#   'warning'  — known operational issue (e.g. TenneT 422 per #25); the
#                absence promotes status to 'warning' but doesn't block
#                publish.
#   'info'     — expected but routinely flaky upstream sources; absence is
#                noted in missing_datasets but doesn't promote status.
#
# Datasets NOT in this dict trigger no status promotion when missing
# (silent absence) — they're either optional or aren't tracked here yet.
DATASET_MISSING_SEVERITY: Dict[str, str] = {
    'entsoe':         'critical',
    'energy_zero':    'critical',
    'entsoe_de':      'info',
    'epex':           'info',
    'elspot':         'info',
    'grid_imbalance': 'warning',  # TenneT 422 cascade per #25
    'nordic_hydro':   'info',     # #3 — leading indicator, not gate-critical
    'air_quality_buurt': 'info',  # transient RIVM/Luchtmeetnet flakiness — track
                                  # so its absence is logged, not silent (stale
                                  # copy otherwise republished with no signal)
    'weather_forecast_buurt': 'info',  # secondary FyE B1 feed (not consumed by
    'solar_forecast_buurt':   'info',  # Augur). data_fetcher coerces a present-
                                  # but-empty envelope (all-locations Open-Meteo
                                  # timeout, gotcha-log.md:95) to None so it lands
                                  # here as 'info' rather than hard-failing the
                                  # completeness gate and aborting the publish.
    # The remaining PRESENT_EMPTY_GRACE_FEEDS (#42) — no count here, a number in
    # prose is not maintained. Registered explicitly at 'warning', NOT left to the
    # implicit 'info' default: unlike the buurt pair these ARE consumed by Augur, and during the grace window their absence
    # means yesterday's file is silently re-copied to docs/ as current. 'info'
    # would make three days of stale weather indistinguishable from a healthy
    # run in the quality report. 'warning' surfaces it without blocking the
    # publish; the streak counter still hard-fails at
    # UPSTREAM_EMPTY_ESCALATION_RUNS.
    'weather_forecast_multi_location': 'warning',
    'solar_forecast':                  'warning',
    'demand_weather_forecast':         'warning',
    'offshore_wind':                   'warning',
    # ned_production joined PRESENT_EMPTY_GRACE_FEEDS on 2026-09-10 after run
    # 34392331572: all six NED.nl fetches timed out inside 50s and the collector
    # published an envelope with no data points, which failed completeness and
    # aborted the publish of 19 healthy feeds. Same 'warning' reasoning as the
    # feeds above — Augur consumes it (solar/wind actual + forecast), so a graced
    # run republishes yesterday's file to docs/, and that must be visible in the
    # report rather than sitting at the implicit 'info'.
    'ned_production':                  'warning',
    # #91: every quality_datasets key needs an entry, or a missing feed never
    # reaches the report while docs/ republishes yesterday's file
    # (tests/unit/test_published_feed_registries.py enforces it). 'warning' =
    # Augur reads it (consolidate.py: load, wind generation + 80m wind, TTF gas);
    # 'info' = it doesn't. Not 'critical' without telling Augur first.
    'load_forecast':       'warning',
    'wind_forecast':       'warning',
    'market_proxies':      'warning',
    'ned_forecast_extended': 'warning',  # for Augur; a missed night cannot be backfilled
    'border_capacity':     'warning',    # idem (#112)
    'cross_border_flows':  'info',
    'gas_flows':           'info',
    'gas_storage':         'info',
    'generation_forecast': 'info',
    'generation_mix':      'info',
    'market_history':      'info',
}

# Back-compat shims: derive the three named lists from the dict so any
# code (tests, other modules) that imported these names continues to work.
# These are read-only — mutate DATASET_MISSING_SEVERITY instead.
REQUIRED_DATASETS = [
    name for name, sev in DATASET_MISSING_SEVERITY.items() if sev == 'critical'
]
EXPECTED_DATASETS = [
    name for name, sev in DATASET_MISSING_SEVERITY.items() if sev in ('critical', 'info')
]
WARNING_IF_MISSING_DATASETS = [
    name for name, sev in DATASET_MISSING_SEVERITY.items() if sev == 'warning'
]


# Consecutive-upstream-empty escalation (#38 review follow-up). An upstream
# data gap is downgraded critical->warning so the pipeline keeps publishing —
# but a *sustained* gap must not degrade silently forever. After this many
# consecutive runs with no upstream data for a feed, it escalates back to a
# hard failure (loud CI alert) instead of a warning.
UPSTREAM_EMPTY_ESCALATION_RUNS = 3

# Feeds eligible for the present-but-empty grace (#42). Membership is not about
# the vendor but about the failure mode: a collector that traps its own
# per-sub-request errors and returns an envelope carrying NO DATA POINTS.
# validate_completeness scores that CRITICAL and aborts the whole publish —
# even though a genuinely *absent* feed here is a non-event, so empty is
# punished harder than missing.
#
# Six are Open-Meteo, collected in one late request wave, where a CDN cooldown
# or connection timeout can empty any of them at once. ned_production is the
# seventh (2026-09-10): collectors/ned.py logs and swallows each per-type fetch
# failure, so an NED.nl timeout produces an envelope with the same zero points.
#
# "No data points" is NOT the same test as "falsy .data", and the difference is
# what makes this list apply to ned_production at all — see present_empty_feeds().
#
# The grace is deliberately time-boxed, not unconditional. Coercing empty→absent
# forever would let a real, sustained outage degrade silently, which is exactly
# what #38's streak counter exists to prevent for the price feeds. So: coerce for
# the first UPSTREAM_EMPTY_ESCALATION_RUNS consecutive runs, then stop coercing
# and let the completeness gate fail the run loudly. Streaks live in the same
# committed data/_upstream_empty_streak.json sidecar as the #38 counters.
PRESENT_EMPTY_GRACE_FEEDS = (
    'weather_forecast_multi_location',
    'solar_forecast',
    'demand_weather_forecast',
    'offshore_wind',
    'weather_forecast_buurt',
    'solar_forecast_buurt',
    'ned_production',
)


def present_empty_feeds(candidates: Dict[str, Any]) -> set:
    """Which of `candidates` are present-but-empty: envelope exists, no data.

    `candidates` maps dataset name -> EnhancedDataSet or None. A feed that is
    None is *absent*, which already routes through the non-blocking missing
    path and is not this function's business.

    The emptiness test deliberately mirrors validate_completeness's own measure
    (`_count_data_points`) instead of testing `not ds.data`. Asking a different
    question than the gate you exist to forestall is how a grace ends up dead on
    arrival, and this one did: the first version of the ned_production
    registration tested truthiness, and `collectors/ned.py` seeds
    `parsed[energy_type] = {}` for every configured type BEFORE it knows whether
    anything parsed. A total NED.nl outage therefore yields

        {'solar': {}, 'wind_onshore': {}, 'wind_offshore': {}}

    which is truthy and carries zero points. Caught in review 2026-09-10 with
    the whole suite green, because the tests asserted the wiring and not the
    predicate. The six Open-Meteo collectors gate their per-location assignment
    on `if location_data:`, so they really do collapse to `{}` — which is why
    truthiness happened to work for them and hid the flaw.
    """
    return {
        name for name, ds in candidates.items()
        if ds is not None and _count_data_points(ds.data) == 0
    }


def update_upstream_empty_streaks(
    prior_streaks: Dict[str, int],
    upstream_empty_now: set,
    tracked_feeds,
) -> Dict[str, int]:
    """Advance the consecutive-upstream-empty counters for a run.

    For each tracked feed: increment its streak if it was upstream-empty this
    run, otherwise reset to 0. Pure — the caller handles persistence. Feeds
    that genuinely failed (vs upstream-empty) reset to 0; that case already
    fails the run through the normal missing-critical path.
    """
    new_streaks: Dict[str, int] = {}
    for feed in tracked_feeds:
        if feed in upstream_empty_now:
            new_streaks[feed] = int(prior_streaks.get(feed, 0)) + 1
        else:
            new_streaks[feed] = 0
    return new_streaks


def escalated_upstream_feeds(
    streaks: Dict[str, int],
    threshold: int = UPSTREAM_EMPTY_ESCALATION_RUNS,
) -> set:
    """Feeds whose upstream-empty streak has reached the escalation threshold —
    a sustained gap that should fail the run loudly rather than warn."""
    return {feed for feed, count in streaks.items() if count >= threshold}


# Persistent-issue escalation, every feed (2026-12-12). A warning that recurs
# run after run becomes background: TenneT's balance_delta was synthesised as
# zeros on 165 daily reports since 2026-06-08, each carrying the same WARNING,
# and nothing escalated because only `critical` blocks and only the streaks above
# count runs. This counts consecutive slots for EVERY recurring issue, keyed
# "<dataset>:<check_name>" (and "<dataset>:missing" for a missing feed whose
# registered severity is warning or worse; an 'info' feed's absence is a
# non-event by registration). It never blocks a run: a key that reaches the
# threshold is listed in the quality report and mailed once per change of the
# key set (scripts/run_collection.sh). Replayed over the 84 reports of the 90
# days to 2026-12-11, 3 slots flags two keys: balance_delta (68) and
# load_forecast:load_cross_field_consistency (5).
PERSISTENT_ISSUE_RUNS = 3
_PERSISTENT_SEVERITIES = ('warning', 'error', 'critical')


def issue_keys(report_dict: Dict[str, Any]) -> set:
    """Keys of the warning-or-worse issues in a quality report dict (to_dict shape)."""
    keys = set()
    for ds in report_dict.get('dataset_reports') or []:
        for issue in ds.get('issues') or []:
            if issue.get('severity') in _PERSISTENT_SEVERITIES:
                keys.add(f"{ds.get('dataset_name')}:{issue.get('check_name')}")
    for name in report_dict.get('datasets_missing') or []:
        if DATASET_MISSING_SEVERITY.get(name, 'info') in _PERSISTENT_SEVERITIES:
            keys.add(f"{name}:missing")
    return keys


def update_issue_streaks(
    prior: Dict[str, Any], keys_now: set, run_date: str
) -> Dict[str, Dict[str, Any]]:
    """Advance per-key counts of consecutive slots (`run_date` = the slot date).
    A key absent this run is dropped (its streak ends); a new key starts at 1.
    A second run for the same slot (an hourly retry, an emergency re-run) does
    not count again. Pure. A malformed prior entry restarts at 1 rather than
    failing the run."""
    streaks: Dict[str, Dict[str, Any]] = {}
    for key in sorted(keys_now):
        old = prior.get(key) if isinstance(prior, dict) else None
        if isinstance(old, dict) and isinstance(old.get('runs'), int):
            same_slot = old.get('last_seen') == run_date
            streaks[key] = {'runs': old['runs'] if same_slot else old['runs'] + 1,
                            'first_seen': old.get('first_seen', run_date),
                            'last_seen': run_date}
        else:
            streaks[key] = {'runs': 1, 'first_seen': run_date, 'last_seen': run_date}
    return streaks


def persistent_issues(
    streaks: Dict[str, Dict[str, Any]], threshold: int = PERSISTENT_ISSUE_RUNS
) -> List[Dict[str, Any]]:
    """Keys at or past the threshold, longest-running first."""
    hits = [{'key': k, **v} for k, v in streaks.items() if v.get('runs', 0) >= threshold]
    return sorted(hits, key=lambda h: (-h['runs'], h['key']))


def _is_timestamp_str(s: Any) -> bool:
    """True if `s` is a string that parses as ISO date or datetime."""
    try:
        datetime.fromisoformat(str(s).replace('Z', '+00:00'))
        return True
    except (ValueError, TypeError):
        return False


def _count_data_points(data: Any, _max_depth: int = 5) -> int:
    """Count records in a possibly nested data dict.

    Heuristic (timestamp-aware, depth-walking — issue #32):
      - If a dict's keys parse as ISO timestamps, it IS the record
        collection — return its length (each entry is one record,
        whether the value is a scalar or a fields-dict).
      - Otherwise recurse into dict children (up to `_max_depth`) and
        sum their counts. Non-dict children contribute 0.
      - A dict with neither timestamp keys nor dict children is a
        snapshot leaf — count as 1.

    Shapes handled:
      flat:     {ts: scalar}                       -> N (top level)
      flat:     {ts: {field: val}}                 -> N (top level)
      2-level:  {loc: {ts: {field: val}}}          -> sum per loc
      3-level:  {kind: {class: {ts: {field}}}}     -> deeper sum (#32)
      mixed:    {series: {metadata, data: {ts}}}   -> recursed; metadata
                sub-dict adds +1 noise per series, swamped by N >> 1 in
                practice (market_history)
      snapshot: {commodity: {field: val}}          -> one record per
                commodity (market_proxies)
    """
    if not isinstance(data, dict) or _max_depth <= 0 or not data:
        return 0
    keys_sample = list(data.keys())[:5]
    if all(_is_timestamp_str(k) for k in keys_sample):
        return len(data)
    dict_children = [v for v in data.values() if isinstance(v, dict)]
    if not dict_children:
        # Non-empty dict with no dict children and no timestamp keys —
        # a snapshot leaf (e.g. one commodity's fields in market_proxies).
        return 1
    return sum(_count_data_points(child, _max_depth - 1) for child in dict_children)


def _check_field_range(
    field_name: str,
    value: float,
    field_ranges: Dict[str, tuple],
) -> bool:
    """Check if a named field's value is within its specific range.

    Returns True if out of range, False if OK or field is unknown.
    """
    if field_name not in field_ranges:
        return False  # Unknown field — don't flag
    min_val, max_val = field_ranges[field_name]
    return value < min_val or value > max_val


def _flatten_to_timestamp_records(data: Dict[str, Any]) -> Dict[str, Any]:
    """
    Flatten a 2-level location/zone-keyed structure into a 1-level
    timestamp-keyed dict so `validate_value_ranges` walks all records.

    Pipeline shapes seen in the wild:
      - 1-level (gas_storage):  {iso_ts: {field: value, ...}, ...}
      - 2-level (weather, nordic_hydro):
            {location_or_zone: {iso_ts: {field: value, ...}, ...}, ...}

    Before this helper, the validator only iterated the outer dict and
    skipped 2-level structures (the inner value was a dict, not numeric),
    silently no-op'ing range checks on weather and the new hydro feed.
    Detected via the #3 security review.

    Heuristic for "is this already flat?": if any of the first few
    top-level keys parses as an ISO timestamp, treat as 1-level and
    return unchanged. Otherwise descend, through extra levels where a member
    holds only further members (NED: {type: {forecast|actual: {ts: ...}}}).
    """
    for key in list(data.keys())[:3]:
        try:
            datetime.fromisoformat(str(key).replace('Z', '+00:00'))
            return data
        except (ValueError, TypeError):
            continue

    flat: Dict[str, Any] = {}
    for outer_key, inner in data.items():
        if not isinstance(inner, dict):
            continue
        # A `metadata` sibling is not data (market_history).
        inner = {k: v for k, v in inner.items() if k != 'metadata'}
        if (inner and all(isinstance(v, dict) for v in inner.values())
                and not _is_timestamp_str(next(iter(inner)))):
            inner = _flatten_to_timestamp_records(inner)
        elif any(isinstance(v, (int, float)) and not _is_timestamp_str(k)
                 for k, v in inner.items()):
            flat[outer_key] = inner   # a snapshot record (market_proxies)
            continue
        for ts, fields in inner.items():
            flat[f"{outer_key}/{ts}"] = fields
    return flat


def validate_value_ranges(
    data: Dict[str, Any],
    data_type: str,
    dataset_name: str,
) -> List[QualityIssue]:
    """
    Check that all scalar values fall within physically reasonable ranges.

    For weather data, uses per-field ranges (temperature, pressure, humidity, etc.)
    instead of a single blanket range. For other data types, uses a single range.

    Args:
        data: The data dictionary from an EnhancedDataSet
        data_type: The data type (e.g., 'energy_price', 'weather')
        dataset_name: Name for reporting

    Returns:
        List of QualityIssue objects
    """
    issues = []
    field_ranges = FIELD_RANGES_BY_TYPE.get(data_type)
    range_spec = VALUE_RANGES.get(data_type) if field_ranges is None else None

    if field_ranges is None and not range_spec:
        return issues

    out_of_range_count = 0
    out_of_range_examples = []

    for timestamp, value in _flatten_to_timestamp_records(data).items():
        if isinstance(value, dict):
            for sub_key, sub_value in value.items():
                if not isinstance(sub_value, (int, float)) or sub_value is None:
                    continue
                if field_ranges is not None:
                    if _check_field_range(sub_key, sub_value, field_ranges):
                        out_of_range_count += 1
                        if len(out_of_range_examples) < 5:
                            fr = field_ranges.get(sub_key, ('?', '?'))
                            out_of_range_examples.append(
                                f"{sub_key}={sub_value} (range {fr[0]}-{fr[1]})"
                            )
                elif sub_value < range_spec['min'] or sub_value > range_spec['max']:
                    out_of_range_count += 1
                    if len(out_of_range_examples) < 5:
                        out_of_range_examples.append(
                            f"{timestamp}/{sub_key}: {sub_value}"
                        )
        elif isinstance(value, (int, float)) and value is not None:
            if field_ranges is not None:
                # Field-first shape ({field: {ts: value}}, grid_imbalance):
                # the flattened key is "field/ts".
                field = str(timestamp).split('/', 1)[0]
                if _check_field_range(field, value, field_ranges):
                    out_of_range_count += 1
                    if len(out_of_range_examples) < 5:
                        lo, hi = field_ranges[field]
                        out_of_range_examples.append(
                            f"{timestamp}={value} (range {lo}-{hi})")
            elif range_spec and (value < range_spec['min'] or value > range_spec['max']):
                out_of_range_count += 1
                if len(out_of_range_examples) < 5:
                    out_of_range_examples.append(f"{timestamp}: {value}")

    if out_of_range_count > 0:
        severity = Severity.ERROR if out_of_range_count > 3 else Severity.WARNING
        if field_ranges is not None:
            msg = (f"{out_of_range_count} {data_type} field values outside "
                   f"their specific ranges")
        else:
            msg = (f"{out_of_range_count} values outside range "
                   f"[{range_spec['min']}, {range_spec['max']}] {range_spec['unit']}")
        issues.append(QualityIssue(
            check_name='value_range',
            severity=severity,
            message=msg,
            details={
                'count': out_of_range_count,
                'examples': out_of_range_examples,
            },
        ))

    return issues


# Threshold for the load cross-field consistency check (#30). A MITM that
# tampers `load_actual` and `forecast_error` independently can produce a
# triple whose per-field bounds pass (#28) but whose internal arithmetic
# is broken — e.g. (load_forecast=70000, load_actual=50000, forecast_error=20000)
# implies a forecast error of 40% of actual load, which is physically
# absurd. Derivation: max observed |forecast_error|/load_actual over the
# Mar-Jun 2026 sample = 18914/70295 = 0.27. 0.40 gives ~48% headroom over
# the worst observed. Re-derive after a full winter cycle if cold-snap
# under-prediction stretches the legit ceiling closer to 0.40.
LOAD_CROSS_FIELD_RATIO_THRESHOLD = 0.4

# Denominator floor (MW) for the load consistency ratio. Prevents
# division blow-up when load_actual is near zero (e.g. early-AM minimum,
# a missing record, or a tampered zero). Below this floor we still
# evaluate the check but use 1000 MW so a small absolute |forecast_error|
# doesn't false-flag.
LOAD_CROSS_FIELD_ACTUAL_FLOOR = 1000.0

# ENTSO-E actual-load (A67) near the real-time edge is INCOMPLETE: the most
# recent hours publish only partial metering and read far below true load
# (observed 2026-07-01: actual ~2.5 GW vs forecast ~8 GW at the edge, tapering
# back to plausible values ~8h earlier). Those provisional actuals inflate
# |forecast_error|/load_actual and trip the consistency check every run — a
# false positive that trains operators to ignore a MITM tripwire. So evaluate
# the cross-field check only on SETTLED records: those whose timestamp is at
# least this many hours in the past (wall-clock). Settled history still gets
# full tamper coverage; only the unreliable real-time edge is skipped. Anchored
# to now() (not the payload's max timestamp) so a fully-settled backtest over
# old data is still checked end-to-end. Verified 2026-07-01 — the provisional
# values do NOT settle within the same day (identical on re-fetch), so this is
# a data characteristic, not a lag we can wait out.
LOAD_ACTUAL_SETTLE_HOURS = 8.0


def validate_load_cross_field_consistency(
    data: Dict[str, Any],
    dataset_name: str,
) -> List[QualityIssue]:
    """
    Cross-field consistency check for the load triple (#30).

    `forecast_error` should be a small fraction of `load_actual`. If
    |forecast_error| / max(|load_actual|, floor) exceeds
    LOAD_CROSS_FIELD_RATIO_THRESHOLD, the record is internally inconsistent
    — either upstream arithmetic is broken or the values were tampered
    independently. Defends against the MITM scenario where the attacker
    flips multiple fields to a triple whose per-field bounds (#28) all pass
    but whose ratio gives the game away.

    Args:
        data:         The load data (1- or 2-level nested by country/timestamp)
        dataset_name: For reporting

    Returns:
        List of QualityIssue. Empty when all records are internally consistent.
    """
    issues: List[QualityIssue] = []
    inconsistent_count = 0
    examples: List[str] = []

    records = _flatten_to_timestamp_records(data)

    def _ts_of(ts_key: str):
        """Parse the datetime out of a flattened key ('NL/<iso>' or '<iso>')."""
        try:
            return datetime.fromisoformat(str(ts_key).split('/')[-1].replace('Z', '+00:00'))
        except ValueError:
            return None

    # Skip the unreliable, still-filling leading edge: only check records whose
    # timestamp is at least LOAD_ACTUAL_SETTLE_HOURS in the past. Anchored to
    # now() so settled history (and backtests over old data) is fully checked.
    settle_cutoff = datetime.now().astimezone() - timedelta(hours=LOAD_ACTUAL_SETTLE_HOURS)

    for ts_key, record in records.items():
        if not isinstance(record, dict):
            continue
        load_actual = record.get('load_actual')
        forecast_error = record.get('forecast_error')
        if not isinstance(load_actual, (int, float)):
            continue
        if not isinstance(forecast_error, (int, float)):
            continue
        # Skip provisional near-real-time actuals (see LOAD_ACTUAL_SETTLE_HOURS).
        dt = _ts_of(ts_key)
        if dt is not None and dt > settle_cutoff:
            continue
        denom = max(abs(load_actual), LOAD_CROSS_FIELD_ACTUAL_FLOOR)
        ratio = abs(forecast_error) / denom
        # Inclusive boundary: the acceptance triple
        # (load_actual=50000, forecast_error=20000) is exactly 0.40 and
        # must flag (#30). The threshold reads as "40% or more is bad".
        if ratio >= LOAD_CROSS_FIELD_RATIO_THRESHOLD:
            inconsistent_count += 1
            if len(examples) < 5:
                examples.append(
                    f"{ts_key}: forecast_error={forecast_error}, "
                    f"load_actual={load_actual}, ratio={ratio:.2f}"
                )

    if inconsistent_count > 0:
        issues.append(QualityIssue(
            check_name='load_cross_field_consistency',
            severity=Severity.WARNING,
            message=(
                f"{inconsistent_count} load records have "
                f"|forecast_error|/load_actual > "
                f"{LOAD_CROSS_FIELD_RATIO_THRESHOLD:.0%} — possible "
                "field-tampered values or broken upstream arithmetic"
            ),
            details={
                'count': inconsistent_count,
                'examples': examples,
                'threshold': LOAD_CROSS_FIELD_RATIO_THRESHOLD,
            },
        ))

    return issues


def _is_dst_transition_data(data: Dict[str, Any]) -> bool:
    """Check if data spans a DST transition day (23 or 25 hour day)."""
    for key in data.keys():
        try:
            dt = datetime.fromisoformat(key.replace('Z', '+00:00'))
            # Check if this date is a DST transition
            from utils.calendar_features import get_dst_info
            _, is_transition, _ = get_dst_info(dt)
            if is_transition:
                return True
        except (ValueError, TypeError):
            continue
    return False


def validate_completeness(
    data: Dict[str, Any],
    dataset_name: str,
    expected_hours: int = 24,
) -> List[QualityIssue]:
    """
    Check that we have a reasonable number of data points.

    DST-aware: on transition days, adjusts expectations (23 or 25 hours
    instead of 24) to avoid false positives.

    Args:
        data: The data dictionary
        dataset_name: Name for looking up expected counts
        expected_hours: Expected number of hourly data points

    Returns:
        List of QualityIssue objects
    """
    issues = []
    actual_points = _count_data_points(data)
    min_expected = EXPECTED_MIN_POINTS.get(dataset_name, expected_hours)

    # On DST transition days, allow 1 fewer point (23h spring-forward)
    if min_expected > 1 and _is_dst_transition_data(data):
        min_expected = max(1, min_expected - 1)

    if actual_points == 0:
        issues.append(QualityIssue(
            check_name='completeness',
            severity=Severity.CRITICAL,
            message=f"No data points collected (expected >= {min_expected})",
            details={'actual': 0, 'expected_min': min_expected},
        ))
    elif actual_points < min_expected:
        # Calculate how incomplete
        ratio = actual_points / min_expected
        severity = Severity.ERROR if ratio < 0.5 else Severity.WARNING
        issues.append(QualityIssue(
            check_name='completeness',
            severity=severity,
            message=f"Only {actual_points} data points (expected >= {min_expected}, "
                    f"{ratio:.0%} complete)",
            details={
                'actual': actual_points,
                'expected_min': min_expected,
                'completeness_ratio': round(ratio, 2),
            },
        ))

    return issues


def validate_null_ratio(
    data: Dict[str, Any],
    max_null_ratio: float = 0.2,
) -> List[QualityIssue]:
    """
    Check that the ratio of null/None values is acceptable.

    Args:
        data: The data dictionary
        max_null_ratio: Maximum acceptable ratio of None values (default 20%)

    Returns:
        List of QualityIssue objects
    """
    issues = []
    total = 0
    null_count = 0

    for value in data.values():
        if isinstance(value, dict):
            for sub_value in value.values():
                total += 1
                if sub_value is None:
                    null_count += 1
        else:
            total += 1
            if value is None:
                null_count += 1

    if total == 0:
        return issues

    null_ratio = null_count / total
    if null_ratio > max_null_ratio:
        severity = Severity.ERROR if null_ratio > 0.5 else Severity.WARNING
        issues.append(QualityIssue(
            check_name='null_ratio',
            severity=severity,
            message=f"{null_count}/{total} values are null ({null_ratio:.0%}), "
                    f"threshold is {max_null_ratio:.0%}",
            details={
                'null_count': null_count,
                'total_count': total,
                'null_ratio': round(null_ratio, 3),
                'threshold': max_null_ratio,
            },
        ))

    return issues


def _extract_timestamp_keys(data: Dict[str, Any], _max_depth: int = 5) -> List[str]:
    """
    Extract timestamp-like keys from data, walking deeper when needed.

    Many datasets nest timestamps under country/location keys, e.g.:
    {'NL': {'2026-03-30T00:00:00+02:00': {...}}, 'DE_LU': {...}}

    Some go deeper (issue #32): ned_production has
    {energy_type: {forecast|actual: {ts: {fields}}}} and market_history
    has {series: {metadata, data: {date: price}}}. Walking only 1 level
    deep missed those.

    Returns:
        List of string keys that look like ISO timestamps. The first
        sub-tree containing timestamps is returned (breadth-first), so
        staleness only inspects one consistent layer of the data.
    """
    if not isinstance(data, dict) or _max_depth <= 0:
        return []
    keys = [k for k in data.keys() if _is_timestamp_str(k)]
    if keys:
        return keys
    for v in data.values():
        if isinstance(v, dict):
            child_keys = _extract_timestamp_keys(v, _max_depth - 1)
            if child_keys:
                return child_keys
    return []


def validate_staleness(
    data: Dict[str, Any],
    max_age_hours: int = 48,
    metadata_anchor_iso: Optional[str] = None,
) -> List[QualityIssue]:
    """
    Check that data is not stale (all timestamps too old).

    Args:
        data: The data dictionary with ISO timestamp keys
        max_age_hours: Maximum acceptable age of newest data point
        metadata_anchor_iso: Optional ISO timestamp from dataset metadata
            (e.g. metadata['end_time']) used as fallback when the data
            shape carries no timestamp-keyed dict — typical for snapshot
            datasets like market_proxies. Without this, snapshots fire
            a misleading "Could not parse any timestamps" warning every
            run (issue #32).

    Returns:
        List of QualityIssue objects
    """
    issues = []
    if not data:
        return issues

    # Find the most recent timestamp
    now = datetime.now().astimezone()
    newest_ts = None

    for key in _extract_timestamp_keys(data):
        try:
            dt = datetime.fromisoformat(str(key).replace('Z', '+00:00'))
            # Date-only ISO (e.g. '2026-06-09', used by market_history)
            # parses as naive — assume Amsterdam wall-clock so the
            # subsequent `now - dt` doesn't raise TypeError. Same anchor
            # convention as `_extract_timestamp_keys`.
            if dt.tzinfo is None:
                dt = dt.replace(tzinfo=now.tzinfo)
            if newest_ts is None or dt > newest_ts:
                newest_ts = dt
        except (ValueError, TypeError):
            continue

    if newest_ts is None and metadata_anchor_iso:
        # Snapshot-shape datasets (no timestamp-keyed dict in data) fall
        # back to the metadata anchor — usually metadata['end_time'].
        try:
            newest_ts = datetime.fromisoformat(
                str(metadata_anchor_iso).replace('Z', '+00:00')
            )
            if newest_ts.tzinfo is None:
                newest_ts = newest_ts.replace(tzinfo=now.tzinfo)
        except (ValueError, TypeError):
            newest_ts = None

    if newest_ts is None:
        issues.append(QualityIssue(
            check_name='staleness',
            severity=Severity.WARNING,
            message="Could not parse any timestamps to check staleness",
        ))
        return issues

    age = now - newest_ts
    age_hours = age.total_seconds() / 3600

    if age_hours > max_age_hours:
        issues.append(QualityIssue(
            check_name='staleness',
            severity=Severity.ERROR,
            message=f"Newest data is {age_hours:.1f}h old (threshold: {max_age_hours}h)",
            details={
                'newest_timestamp': newest_ts.isoformat(),
                'age_hours': round(age_hours, 1),
                'threshold_hours': max_age_hours,
            },
        ))

    return issues


def validate_duplicate_timestamps(
    data: Dict[str, Any],
) -> List[QualityIssue]:
    """
    Check for suspicious timestamp patterns that suggest data issues.

    Dict keys are unique by definition, so true duplicates can't exist.
    Instead, this checks for:
    - Multiple points resolving to the same minute (normalization issue)
    - Very low ratio of unique timestamps to data points

    Note: sub-hourly data (e.g., 15-min ENTSO-E since Oct 2025) legitimately
    has 4 points per hour, so we check at minute granularity, not hour.
    """
    issues = []
    if not data or len(data) < 2:
        return issues

    # Check at minute granularity (catches true duplicates without
    # false-flagging 15-min resolution data)
    minutes_seen = set()
    parseable = 0
    for key in _extract_timestamp_keys(data):
        try:
            dt = datetime.fromisoformat(str(key).replace('Z', '+00:00'))
            minute_key = dt.strftime('%Y-%m-%d %H:%M')
            minutes_seen.add(minute_key)
            parseable += 1
        except (ValueError, TypeError):
            continue

    if parseable > 0 and len(minutes_seen) < parseable * 0.5:
        issues.append(QualityIssue(
            check_name='duplicate_timestamps',
            severity=Severity.WARNING,
            message=f"Only {len(minutes_seen)} unique timestamps from {parseable} data points "
                    f"(possible normalization issue)",
            details={
                'unique_timestamps': len(minutes_seen),
                'total_points': parseable,
            },
        ))

    return issues


# --- Data type to range mapping for automatic validation ---
# Maps data_type from metadata to the VALUE_RANGES key to use.
#
# NOTE: 'weather' and 'gas_storage' are SENTINEL keys (their values match
# themselves, not VALUE_RANGES entries). validate_value_ranges checks
# FIELD_RANGES_BY_TYPE first and routes those types to per-field validation
# instead of a blanket scalar range. Adding a `VALUE_RANGES['gas_storage']`
# entry would be unreachable — the sentinel is what activates the per-field
# path. Same for 'weather'.
DATA_TYPE_RANGE_MAP = {
    'energy_price': 'energy_price',
    'wind_generation': 'generation_mw',
    'wind_weather': 'wind_speed',
    'offshore_wind': 'weather',          # same field names as the onshore weather feeds
    'energy_production': 'energy_production',
    'energy_forecast': 'energy_forecast',
    'air': 'air',
    'market_proxies': 'market',
    'market_history': 'market',
    'gas_flows': 'gas_flows',
    'solar': 'solar',                    # routed via FIELD_RANGES_BY_TYPE (#28)
    'weather': 'weather',                # routed via FIELD_RANGES_BY_TYPE
    'load': 'load',                      # routed via FIELD_RANGES_BY_TYPE (#28)
    'generation': 'generation_mw',
    'grid_imbalance': 'grid_imbalance',  # routed via FIELD_RANGES_BY_TYPE (price + MW)
    'cross_border_flows': 'flow_mw',
    'gas_storage': 'gas_storage',        # routed via FIELD_RANGES_BY_TYPE
    'hydro_reservoir': 'hydro_reservoir',  # routed via FIELD_RANGES_BY_TYPE
    'border_capacity': 'border_capacity',  # routed via FIELD_RANGES_BY_TYPE, per direction
    # Aliases for collector-emission data_types that aren't pinned by
    # EXPECTED_DATA_TYPE (opus M2 belt-and-suspenders). EXPECTED_DATA_TYPE
    # already rewrites solar_forecast/load_forecast to canonical 'solar'/
    # 'load' for the pipeline, but a future-added solar/load dataset
    # NOT in EXPECTED_DATA_TYPE would otherwise get zero range validation
    # because DATA_TYPE_RANGE_MAP.get('solar_irradiance') was None.
    'solar_irradiance': 'solar',
    'load_forecast':    'load',
}

# Invariant (refactoring-guide H2): every DATA_TYPE_RANGE_MAP entry whose
# value matches a key in FIELD_RANGES_BY_TYPE must actually exist there.
# Without this, a typo or stale entry silently no-ops `validate_value_ranges`
# on that data_type at production time. Module-load assert means a missing
# entry is caught at import (test-collection), not at first poisoned value.
_FIELD_RANGE_TARGETS = {
    v for v in DATA_TYPE_RANGE_MAP.values() if v in FIELD_RANGES_BY_TYPE
}
_DECLARED_FIELD_RANGE_TYPES = set(FIELD_RANGES_BY_TYPE.keys())
_routed = {v for v in DATA_TYPE_RANGE_MAP.values()
           if v not in VALUE_RANGES and v in FIELD_RANGES_BY_TYPE}
# Every routed-to-FIELD_RANGES target must have an entry. Conversely, any
# self-mapping data_type ('solar' -> 'solar') that's NOT in either registry
# would silently skip validation — also catch that here.
_self_mapped = {k for k, v in DATA_TYPE_RANGE_MAP.items() if k == v}
_self_mapped_missing = _self_mapped - _DECLARED_FIELD_RANGE_TYPES - set(VALUE_RANGES.keys())
assert not _self_mapped_missing, (
    f"DATA_TYPE_RANGE_MAP self-mapped entries lack FIELD_RANGES_BY_TYPE/"
    f"VALUE_RANGES coverage: {_self_mapped_missing}. Either add the field "
    "ranges or change the mapping target."
)
del _FIELD_RANGE_TARGETS, _DECLARED_FIELD_RANGE_TYPES, _routed
del _self_mapped, _self_mapped_missing

# Per-dataset staleness threshold overrides (hours). The default 48h applies
# to most feeds; GIE AGSI+ publishes with a documented 2-3 day lag, so 96h
# is the right floor before flagging (issue #24).
#
# Note the parallel-registry pattern: STALENESS_OVERRIDES is keyed by
# dataset_name (pipeline truth) while FIELD_RANGES_BY_TYPE is keyed by
# data_type (semantic). For datasets where these coincide (gas_storage)
# this is invisible; for the future case where they don't, look up via
# `get_dataset_validation_config()` below — that function is the single
# point of truth for "what does the pipeline know about this dataset?".
STALENESS_OVERRIDES = {
    'gas_storage': 96,
    # ENTSO-E A72 Nordic hydro reservoirs publish weekly with a 2-3 week
    # publication lag, so the default 48h threshold would always trip.
    # 28 days (672h) flags only genuinely stale data while accommodating
    # normal publication delays and bank-holiday weeks.
    'nordic_hydro': 672,
    # Daily market closes: no trades at the weekend, so every Sunday run saw
    # Friday's close at 66-67.5h and set overall_status=error (#36, H4;
    # measured over the 2026-09 Sunday reports, Mondays clean). 96h is the
    # flat fix, matching gas_storage; the cost is that an outage starting
    # Friday is flagged on Tuesday. Multi-day exchange holidays
    # (Easter) still exceed it — that is the trading-day-aware fix.
    'market_proxies': 96,
    'market_history': 96,
}


# Expected data_type per pipeline dataset_name. When the pipeline's dataset
# name is one of these keys, the expected data_type is the source of truth
# for validation routing — even if metadata.data_type from the upstream API
# says otherwise. Defends against MITM-controlled metadata steering
# validation to a more lenient field-range registry (security audit MEDIUM,
# CWE-20). Datasets whose name is not in this map fall back to trusting
# metadata.data_type (no expected-type pin).
EXPECTED_DATA_TYPE = {
    # Energy-price feeds (highest-value MITM target — spoofing data_type
    # could route EUR/MWh values through weather field-range validation
    # and silently pass nonsense). Security audit MEDIUM CWE-20 on
    # 7c0de64. The five price feeds share the same data_type because
    # they're separate sub-sources of `energy_price_forecast`.
    'entsoe':                          'energy_price',
    'entsoe_de':                       'energy_price',
    'energy_zero':                     'energy_price',
    'epex':                            'energy_price',
    'elspot':                          'energy_price',
    # Existing entries (a74f662). Note: some legacy entries below pin to
    # validation-routing aliases ('weather' / 'solar' / 'load' / 'generation')
    # rather than the actual collector emission ('demand_weather' /
    # 'solar_irradiance' / 'load_forecast' / 'generation_by_type'). The
    # aliases keep range validation routed correctly through
    # DATA_TYPE_RANGE_MAP at the cost of a warning per run. Separate cleanup
    # to align the collectors with the validation registry is a follow-up.
    'gas_storage':                     'gas_storage',
    'weather_forecast_multi_location': 'weather',
    'weather_forecast_buurt':          'weather',
    'demand_weather_forecast':         'weather',
    'solar_forecast':                  'solar',
    'solar_forecast_buurt':            'solar',
    'grid_imbalance':                  'grid_imbalance',
    'cross_border_flows':              'cross_border_flows',
    'load_forecast':                   'load',
    'generation_forecast':             'generation',
    'generation_mix':                  'generation',
    # Newly pinned feeds (reviewer follow-up to 7c0de64). These match the
    # actual collector emissions so no mismatch warning fires; they pin
    # the data_type so a MITM-spoofed metadata.data_type cannot redirect
    # validation.
    'wind_forecast':                   'wind_generation',
    'offshore_wind':                   'offshore_wind',
    'ned_production':                  'energy_production',
    'ned_forecast_extended':           'energy_forecast',
    'market_proxies':                  'market_proxies',
    'market_history':                  'market_history',
    'gas_flows':                       'gas_flows',
    'air_quality_buurt':               'air',
    'nordic_hydro':                    'hydro_reservoir',
    'border_capacity':                 'border_capacity',
}


def get_dataset_validation_config(
    dataset_name: str,
    data_type: str,
) -> Dict[str, Any]:
    """
    Single lookup point for per-dataset validation config.

    Internally consults FIELD_RANGES_BY_TYPE (keyed by data_type, since
    field semantics are per-type) and STALENESS_OVERRIDES (keyed by
    dataset_name, since publish-cadence overrides are per-dataset). When
    debugging "what does the pipeline know about <dataset>?", this is the
    single function to call (refactoring review tier-2 finding #8).

    Args:
        dataset_name: Pipeline identifier (e.g. 'gas_storage', 'weather_forecast_buurt')
        data_type:    Semantic type from metadata (e.g. 'gas_storage', 'weather')

    Returns:
        Dict with keys:
          field_ranges    - per-field (min, max) dict or None if no per-field config
          staleness_hours - max age in hours (default 48)
    """
    return {
        'field_ranges': FIELD_RANGES_BY_TYPE.get(data_type),
        'staleness_hours': STALENESS_OVERRIDES.get(dataset_name, 48),
    }


def validate_dataset(
    dataset: EnhancedDataSet,
    dataset_name: str,
    previous: Optional[EnhancedDataSet] = None,
) -> DatasetQualityReport:
    """
    Run all quality checks on a single dataset.

    Args:
        dataset: The EnhancedDataSet to validate
        dataset_name: Name for the report
        previous: The same dataset from an earlier day's run, if there is one

    Returns:
        DatasetQualityReport with all findings
    """
    raw_data_type = dataset.metadata.get('data_type', 'unknown')
    source = dataset.metadata.get('source', 'unknown')
    data_points = _count_data_points(dataset.data)

    # Security defense (CWE-20): if the pipeline registers an expected
    # data_type for this dataset name, prefer it over the upstream-provided
    # metadata.data_type. Prevents an attacker MITMing the source API and
    # setting metadata.data_type='weather' on a non-weather payload to
    # steer the validator to a more lenient field-range registry. We log
    # a warning so the mismatch is visible in the run log.
    expected = EXPECTED_DATA_TYPE.get(dataset_name)
    if expected is not None and raw_data_type != expected:
        logger.warning(
            f"[DQ:{dataset_name}] metadata.data_type='{raw_data_type}' "
            f"does not match registered expected '{expected}' — using "
            f"expected for validation routing"
        )
        data_type = expected
    else:
        data_type = raw_data_type

    # Single point of truth for per-dataset config (#8): one call covers
    # field_ranges + staleness so future per-dataset config additions
    # have one place to land.
    config = get_dataset_validation_config(dataset_name, data_type)

    report = DatasetQualityReport(
        dataset_name=dataset_name,
        data_type=data_type,
        source=source,
        data_points=data_points,
    )

    checks_run = 0
    checks_failed = 0

    # 1. Completeness check
    checks_run += 1
    completeness_issues = validate_completeness(dataset.data, dataset_name)
    if completeness_issues:
        checks_failed += 1
        report.issues.extend(completeness_issues)

    # 2. Null ratio check
    checks_run += 1
    null_issues = validate_null_ratio(dataset.data)
    if null_issues:
        checks_failed += 1
        report.issues.extend(null_issues)

    # 3. Value range check (if we know the data type)
    range_type = DATA_TYPE_RANGE_MAP.get(data_type)
    if range_type:
        checks_run += 1
        range_issues = validate_value_ranges(dataset.data, range_type, dataset_name)
        if range_issues:
            checks_failed += 1
            report.issues.extend(range_issues)

    # 3b. Load cross-field consistency (#30). Defence-in-depth beyond
    # the per-field bounds (#28): a MITM can stay inside per-field
    # bounds while tampering load_actual + forecast_error to an
    # internally-inconsistent triple.
    if data_type == 'load':
        checks_run += 1
        cross_issues = validate_load_cross_field_consistency(
            dataset.data, dataset_name
        )
        if cross_issues:
            checks_failed += 1
            report.issues.extend(cross_issues)

    # 4. Staleness check. Snapshot datasets (e.g. market_proxies) have
    # no timestamp-keyed dict; fall back to metadata's end/start_time so
    # they don't fire a misleading "could not parse" warning (#32).
    checks_run += 1
    staleness_anchor = (
        dataset.metadata.get('end_time') or dataset.metadata.get('start_time')
    )
    staleness_issues = validate_staleness(
        dataset.data,
        max_age_hours=config['staleness_hours'],
        metadata_anchor_iso=staleness_anchor,
    )
    if staleness_issues:
        checks_failed += 1
        report.issues.extend(staleness_issues)

    # 5. Duplicate timestamp check
    checks_run += 1
    dup_issues = validate_duplicate_timestamps(dataset.data)
    if dup_issues:
        checks_failed += 1
        report.issues.extend(dup_issues)

    # 5a. Holes inside any series, every dataset
    checks_run += 1
    gap_issues = validate_series_gaps(dataset.data)
    if gap_issues:
        checks_failed += 1
        report.issues.extend(gap_issues)

    # 5b. Flatline / zero-share, registered series only (NEVER_FLAT_SERIES)
    if dataset_name in NEVER_FLAT_SERIES:
        checks_run += 1
        flat_issues = validate_flatline(dataset.data, dataset_name)
        if flat_issues:
            checks_failed += 1
            report.issues.extend(flat_issues)

    # 5c. Stuck series and repeated days, every dataset
    checks_run += 1
    stuck_issues = validate_stuck_or_repeated(
        dataset.data, dataset_name, previous.data if previous else None)
    if stuck_issues:
        checks_failed += 1
        report.issues.extend(stuck_issues)

    # 6. Collector-emitted quality issues — surface anything the collector
    # itself flagged in metadata['collector_quality_issues'] so domain-specific
    # signals (e.g. Luchtmeetnet station_completeness, issue #12) flow into the
    # same pipeline-level gate as the generic checks above.
    for issue_dict in dataset.metadata.get('collector_quality_issues', []) or []:
        checks_run += 1
        try:
            severity = Severity(issue_dict['severity'])
        except (KeyError, ValueError):
            # Unknown / missing severity → conservative downgrade to WARNING
            # so a malformed collector emission doesn't silently look benign.
            severity = Severity.WARNING
        # Only count toward checks_failed when severity warrants attention.
        # INFO-severity collector signals are informational only and must
        # not inflate the failed-checks count (PR #16 review MEDIUM-1).
        if severity in (Severity.WARNING, Severity.ERROR, Severity.CRITICAL):
            checks_failed += 1
        report.issues.append(QualityIssue(
            check_name=issue_dict.get('check_name', 'collector_issue'),
            severity=severity,
            message=issue_dict.get('message', ''),
            details=issue_dict.get('details'),
        ))

    report.checks_passed = checks_run - checks_failed
    report.checks_failed = checks_failed

    # Log summary
    if report.issues:
        for issue in report.issues:
            log_func = {
                Severity.INFO: logger.info,
                Severity.WARNING: logger.warning,
                Severity.ERROR: logger.error,
                Severity.CRITICAL: logger.critical,
            }.get(issue.severity, logger.warning)
            log_func(f"[DQ:{dataset_name}] {issue.check_name}: {issue.message}")
    else:
        logger.info(f"[DQ:{dataset_name}] All {checks_run} quality checks passed")

    return report


# Holes inside a series (FMEA rows 5 and 9; 2026-12-28). Needs no history and no list:
# each series is measured against its own step, in UTC, so a 23- or 25-hour day is not a
# hole. SERIES_GAP_SHARE = 0.10 fires on 4 of the 90 slots to 2026-12-27 (DE_LU load
# actuals 3x, BE solar 1x). Replay: scripts/measure_check_coverage.py --replay N.
# A border direction counts as present when the opposite one has a value: in June 2026
# GB->NL was absent on hours NL->GB flowed, probably omitted zeros. A border lost
# altogether is `border_completeness` (entsoe_flows).
# Not seen here: rows missing at the start or end (the span check counts whole days, and
# the daily run waits for a full ENTSO-E price day), and daily or slower series, whose
# weekend gaps are normal. `*_net` fields are left out: entsoe_flows writes none when
# both directions are 0. Nor every second point missing: that reads as a slower series.
SERIES_GAP_SHARE = 0.10
SERIES_GAP_MIN_POINTS = 12   # expected, holes included
SERIES_GAP_MAX_STEP_MINUTES = 720


def _numeric_series(data: Any, path: str = '') -> Dict[str, List[datetime]]:
    """Every numeric series in a dataset: 'member/field' -> its timestamps with a value."""
    if not isinstance(data, dict) or not data:
        return {}
    if not _is_timestamp_str(next(iter(data))):
        out: Dict[str, List[datetime]] = {}
        for key, child in data.items():
            out.update(_numeric_series(child, f"{path}/{key}" if path else str(key)))
        return out
    series: Dict[str, List[datetime]] = {}
    for ts, record in data.items():
        try:
            when = datetime.fromisoformat(str(ts).replace('Z', '+00:00'))
        except (ValueError, TypeError):
            continue
        for field, value in (record.items() if isinstance(record, dict) else [('', record)]):
            if isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value):
                name = '/'.join(p for p in (path, str(field)) if p) or 'value'
                series.setdefault(name, []).append(when)
    return series


def validate_series_gaps(data: Dict[str, Any]) -> List[QualityIssue]:
    """One WARNING naming the series that miss SERIES_GAP_SHARE or more of the points
    between their first and last. Never blocks; recurring, it is mailed."""
    short: Dict[str, float] = {}
    judged = 0
    series = _numeric_series(data)
    for name, times in series.items():
        if name.endswith('_net'):
            continue
        parent, _, field = name.rpartition('/')
        if '→' in field:
            back = '→'.join(reversed(field.split('→')))
            times = times + series.get(f'{parent}/{back}' if parent else back, [])
        stamps = sorted({t.timestamp() for t in times})
        steps = [b - a for a, b in zip(stamps, stamps[1:]) if b > a]
        if not steps:
            continue
        step = Counter(steps).most_common(1)[0][0]
        if step > SERIES_GAP_MAX_STEP_MINUTES * 60:
            continue
        missing = sum(s / step - 1 for s in steps if s > step)
        if len(stamps) + missing < SERIES_GAP_MIN_POINTS:
            continue
        judged += 1
        share = missing / (len(stamps) + missing)
        if share >= SERIES_GAP_SHARE:
            short[name] = round(share, 2)
    if not short:
        return []
    worst = sorted(short.items(), key=lambda kv: -kv[1])
    listed = ', '.join(f"{n} ({s:.0%})" for n, s in worst[:5])
    return [QualityIssue(
        check_name='series_gaps',
        severity=Severity.WARNING,
        message=f"{len(short)} of {judged} series have holes: {listed}",
        details={'judged': judged, 'missing_share': dict(worst[:50])},
    )]


# Flatline / zero-share check (FMEA rows 1 and 6; 2026-12-12).
# Membership is explicit, not learned from each series' own history: measured over
# the 60 daily slots to 2026-12-11, grid_imbalance balance_delta was 100% zero on
# every one of them, so a history-relative check would have called that normal. And
# the series a history baseline could learn are mostly bimodal by nature (cdd in
# winter, precipitation, one-way flows, NL nuclear all have whole zero days).
# A listed series fires when at least FLATLINE_SHARE of its points are 0, or one
# value repeats for at least that share in one unbroken run. Over the same 60 slots
# no listed price, load, DE wind or wind-forecast series reached 0.11 by either
# measure (largest: wind_forecast NL/wind_offshore's run, 0.10); entsoe_de is left
# out (DE prices sit at 0 for up to 26% of a day). One issue per series, check_name
# 'flatline:<series>', so a second series going flat changes the persistent-issue
# key set and is mailed, instead of hiding under a key that is already persistent.
# Paths are relative to the dataset's data: '' = {ts: value}; 'x' = data['x'][ts] or
# data[ts]['x']; 'NL/x' = data['NL']['x'][ts] or data['NL'][ts]['x']. A path that resolves
# to nothing is skipped silently, so tests/unit/test_data_quality.py pins each entry's shape.
FLATLINE_SHARE = 0.5
FLATLINE_MIN_POINTS = 8
NEVER_FLAT_SERIES: Dict[str, tuple] = {
    'entsoe':         ('',),
    'energy_zero':    ('',),
    'epex':           ('',),
    'elspot':         ('',),
    'grid_imbalance': ('imbalance_price', 'balance_delta'),
    'load_forecast':  ('NL/load_forecast', 'NL/load_actual',
                       'DE_LU/load_forecast', 'DE_LU/load_actual'),
    'generation_mix': ('NL/wind_onshore_actual', 'NL/wind_offshore_actual',
                       'DE_LU/wind_onshore_actual', 'DE_LU/wind_offshore_actual'),
    'wind_forecast':  ('NL/wind_offshore', 'DE_LU/wind_offshore'),
    # Not solar (nights) nor wind_offshore (can sit at rated power).
    'ned_forecast_extended': ('wind_onshore/volume_kwh', 'load/volume_kwh'),
}


def _series_values(data: Dict[str, Any], path: str) -> List[float]:
    """Numeric values of one series in timestamp order; [] if the path is absent.
    Accepts both a named series ({..., x: {ts: v}}) and a field ({..., ts: {x: v}})."""
    def walk(node: Any, keys: List[str]) -> Any:
        for key in keys:
            node = node.get(key) if isinstance(node, dict) else None
        return node

    parts = path.split('/') if path else []
    node = walk(data, parts)
    field = None
    if not (isinstance(node, dict) and node and _is_timestamp_str(next(iter(node)))):
        if not parts:
            return []
        node, field = walk(data, parts[:-1]), parts[-1]
    if not isinstance(node, dict):
        return []
    def when(ts: str):
        # Parsed, not string order: on the October DST day 02:xx+01:00 sorts
        # before 02:xx+02:00 as text, which would interleave the doubled hour.
        try:
            return (0, datetime.fromisoformat(str(ts).replace('Z', '+00:00')).timestamp())
        except (ValueError, TypeError):
            return (1, 0.0)

    values = []
    for ts in sorted(node, key=when):
        v = node[ts] if field is None else (
            node[ts].get(field) if isinstance(node[ts], dict) else None)
        if isinstance(v, (int, float)) and not isinstance(v, bool):
            values.append(float(v))
    return values


def validate_flatline(data: Dict[str, Any], dataset_name: str) -> List[QualityIssue]:
    """One WARNING per registered series of this dataset that is mostly zero or
    frozen. Never blocks; recurring, it reaches the persistent-issue mail."""
    issues = []
    for path in NEVER_FLAT_SERIES.get(dataset_name, ()):
        values = _series_values(data, path)
        n = len(values)
        if n < FLATLINE_MIN_POINTS:
            continue
        zero_share = sum(1 for v in values if v == 0) / n
        run = best = 1
        for a, b in zip(values, values[1:]):
            run = run + 1 if a == b else 1
            best = max(best, run)
        if zero_share >= FLATLINE_SHARE or best / n >= FLATLINE_SHARE:
            series = path or 'value'
            issues.append(QualityIssue(
                check_name=f'flatline:{series}',
                severity=Severity.WARNING,
                message=(f"{series} mostly zero or frozen: {zero_share:.0%} zero, "
                         f"longest constant run {best} of {n} points"),
                details={'series': series, 'points': n,
                         'zero_share': round(zero_share, 2), 'longest_constant_run': best},
            ))
    return issues


# Stuck series and repeated days, every feed (FMEA row 6; 2026-12-28). Needs no list of
# series, only of exceptions; NEVER_FLAT_SERIES above is stricter for the ones it names.
# Limits from 200 slots to 2026-12-27. What stays flat or repeats by nature is left out:
# a full cloud cover or its weather code, an air-quality index in five steps, a reactor at
# rated power, the British cable at its maximum, the calendar. Of the rest, no series held
# one non-zero value for 60% of its points, and none repeated an earlier day for 90%.
NATURALLY_FLAT_DATASETS = frozenset({'calendar_features'})
NATURALLY_FLAT_FIELDS = frozenset({
    'AQI', 'cloud_cover', 'weather_code', 'cape', 'nuclear_availability',
    'NL→GB', 'GB→NL', 'NL_GB_net',
    'week_ahead',   # border_capacity: one value for a whole week is normal
})
# Members left out of both checks: a cable offers the same capacity for weeks (NL to DK_1 would
# have fired on 356 of 362 evenings of 2026). DE_LU and BE stay in: they would have fired on 45,
# all in January and February, when ENTSO-E served one value for every hour.
NATURALLY_FLAT_MEMBERS = {
    'border_capacity': frozenset(f'{a}_to_{b}' for z in ('GB', 'DK_1', 'NO_2')
                                 for a, b in (('NL', z), (z, 'NL'))),
}
# Never 0 for half a day in those slots, so a run of zeros counts as stuck too.
NEVER_ZERO_FIELDS = frozenset({
    'temperature', 'apparent_temperature', 'dew_point', 'humidity', 'pressure', 'visibility',
    'air_density', 'wind_speed', 'wind_speed_10m', 'wind_speed_80m', 'wind_speed_120m',
    'wind_speed_180m', 'wind_gusts_10m', 'PM10', 'PM25', 'fossil_gas_actual',
    'load_forecast', 'load_actual', 'wind_onshore', 'wind_total',
})
STUCK_SHARE = 0.6
REPEAT_SHARE = 0.9
REPEAT_MIN_POINTS = 12
REPEAT_MIN_DISTINCT = 5
REPEAT_MAX_DAYS = 7


def _values_by_time(data: Any, path: str = '') -> Dict[str, Dict[float, float]]:
    """'member/field' -> {epoch seconds: value}, for every numeric series."""
    out: Dict[str, Dict[float, float]] = {}
    if not isinstance(data, dict) or not data:
        return out
    if not _is_timestamp_str(next(iter(data))):
        for key, child in data.items():
            out.update(_values_by_time(child, f"{path}/{key}" if path else str(key)))
        return out
    for ts, record in data.items():
        try:
            when = datetime.fromisoformat(str(ts).replace('Z', '+00:00')).timestamp()
        except (ValueError, TypeError, OverflowError):
            continue
        for field, value in (record.items() if isinstance(record, dict) else [('', record)]):
            if isinstance(value, (int, float)) and not isinstance(value, bool) and isfinite(value):
                name = '/'.join(p for p in (path, str(field)) if p) or 'value'
                out.setdefault(name, {})[when] = value
    return out


def validate_stuck_or_repeated(
    data: Dict[str, Any], dataset_name: str, previous: Optional[Dict[str, Any]] = None,
) -> List[QualityIssue]:
    """At most two WARNINGs: series holding one value, and series whose values equal those
    of 1 to 7 days before (within this feed, or in `previous`, an earlier run's data).
    Never blocks; recurring, it is mailed."""
    if dataset_name in NATURALLY_FLAT_DATASETS:
        return []
    before = _values_by_time(previous) if previous else {}
    stuck: Dict[str, float] = {}
    repeated: Dict[str, int] = {}
    for name, series in _values_by_time(data).items():
        field = name.rpartition('/')[2]
        if len(series) < REPEAT_MIN_POINTS or field in NATURALLY_FLAT_FIELDS:
            continue
        if name.partition('/')[0] in NATURALLY_FLAT_MEMBERS.get(dataset_name, ()):
            continue
        values = [series[t] for t in sorted(series)]
        best = run = 0
        last = None
        for v in values:
            run = run + 1 if v == last else 1
            last = v
            if v != 0 or field in NEVER_ZERO_FIELDS:
                best = max(best, run)
        if best / len(values) >= STUCK_SHARE:
            stuck[name] = round(best / len(values), 2)
            continue
        # Apart, not merged: a wholly shifted feed differs from itself a day earlier.
        for days, known in product(range(1, REPEAT_MAX_DAYS + 1), (before.get(name, {}), series)):
            shift = 86400 * days
            pairs = [(v, known[t - shift]) for t, v in series.items()
                     if v != 0 and t - shift in known]
            same = [v for v, old in pairs if v == old]
            if (len(pairs) >= REPEAT_MIN_POINTS and len(same) >= REPEAT_SHARE * len(pairs)
                    and len(set(same)) >= REPEAT_MIN_DISTINCT):
                repeated[name] = days
                break
    issues = []
    for check, found, text in (
            ('stuck_series', stuck, 'hold one value for {:.0%} of their points or more'.format(STUCK_SHARE)),
            ('repeated_day', repeated, 'carry the values of an earlier day')):
        if found:
            issues.append(QualityIssue(
                check_name=check,
                severity=Severity.WARNING,
                message=f"{len(found)} series {text}: {', '.join(list(found)[:5])}",
                details={'share' if check == 'stuck_series' else 'days_back': dict(list(found.items())[:50])},
            ))
    return issues


# Day-ahead price agreement (memory/fmea.md row 10). ENTSO-E and Nord Pool Elspot
# both publish the NL SDAC price, EUR/MWh before taxes, so at every shared
# timestamp they must match (Elspot keeps each hour's first quarter). Replayed over 117 slots to 2026-12-12 (~2,800 hours): largest
# difference 0.00. EnergyZero is excluded (retail EUR/kWh incl. VAT), and so is
# EPEX: its Awattar endpoint is api.awattar.at, an Austrian price.
PRICE_AGREEMENT_PAIR = ('entsoe', 'elspot')
PRICE_AGREEMENT_TOL_EUR_MWH = 0.5


def _prices_by_instant(dataset: EnhancedDataSet) -> Dict[datetime, float]:
    """{aware instant: price}; keyed by instant, so both DST fall-back hours stay."""
    prices = {}
    for timestamp, price in dataset.data.items():
        if not isinstance(price, (int, float)) or isinstance(price, bool) or not isfinite(price):
            continue
        try:
            delivery = datetime.fromisoformat(timestamp)
        except (TypeError, ValueError):
            continue
        if delivery.utcoffset() is not None:
            prices[delivery] = price
    return prices


def _check_price_agreement(
    datasets: Dict[str, Optional[EnhancedDataSet]],
    reports: List[DatasetQualityReport],
) -> None:
    """Warn on both feeds when any shared hour differs; it cannot tell which is wrong."""
    series = {}
    for name in PRICE_AGREEMENT_PAIR:
        ds = datasets.get(name)
        if ds is None or (ds.metadata.get('country_code'), ds.metadata.get('units'),
                          ds.metadata.get('market')) != ('NL', 'EUR/MWh', 'day-ahead'):
            return
        series[name] = _prices_by_instant(ds)
    a, b = (series[n] for n in PRICE_AGREEMENT_PAIR)
    hours = a.keys() & b.keys()
    if not hours:
        return
    bad = sorted(h for h in hours if abs(a[h] - b[h]) > PRICE_AGREEMENT_TOL_EUR_MWH)
    for report in reports:
        if report.dataset_name not in series:
            continue
        if not bad:
            report.checks_passed += 1
            continue
        report.checks_failed += 1
        first = bad[0]
        report.issues.append(QualityIssue(
            check_name='day_ahead_price_agreement',
            severity=Severity.WARNING,
            message=(f"NL day-ahead price: ENTSO-E and Elspot differ by more than "
                     f"{PRICE_AGREEMENT_TOL_EUR_MWH} EUR/MWh in {len(bad)} of {len(hours)} shared timestamps"),
            details={
                'compared_sources': list(PRICE_AGREEMENT_PAIR),
                'shared_timestamps': len(hours),
                'disagreeing_timestamps': len(bad),
                'first_disagreement': {'timestamp': first.isoformat(), 'entsoe': a[first], 'elspot': b[first]},
            },
        ))


def validate_pipeline(
    datasets: Dict[str, Optional[EnhancedDataSet]],
    upstream_empty: Optional[set] = None,
    previous: Optional[Dict[str, EnhancedDataSet]] = None,
) -> PipelineQualityReport:
    """
    Run quality checks on all datasets from a pipeline run.

    Args:
        datasets: Dict mapping dataset names to EnhancedDataSet (or None if failed)
        upstream_empty: Optional set of dataset names that are missing because
            the upstream source published no data for the window (as opposed to
            a collector/API failure). A critical dataset that is merely
            upstream-empty is downgraded to a 'warning' so a temporary source
            outage doesn't block publishing the healthy feeds. See
            collectors.base.UpstreamNoDataError.
        previous: Optional datasets of an earlier day's run, same names

    Returns:
        PipelineQualityReport with all findings
    """
    upstream_empty = set(upstream_empty or ())
    report = PipelineQualityReport(
        timestamp=datetime.now().astimezone().isoformat(),
    )

    # Single pass over the consolidated severity registry. Log level
    # tracks severity so an absent critical dataset is flagged as a
    # warning in the operator log, while an info-severity flake is
    # quietly noted. Upstream-empty datasets are logged distinctly so the
    # operator sees "source gap" rather than "collector broke".
    _missing_log = {
        'critical': logger.warning,
        'warning':  logger.warning,
        'info':     logger.info,
    }
    for name, severity in DATASET_MISSING_SEVERITY.items():
        if name in datasets and datasets[name] is not None:
            continue
        report.missing_datasets.append(name)
        if name in upstream_empty:
            report.upstream_empty_datasets.append(name)
            logger.warning(
                f"[DQ:pipeline] Dataset '{name}' is missing — upstream "
                f"published no data for the window (severity={severity}, "
                f"downgraded to warning; healthy feeds still publish)"
            )
            continue
        log_fn = _missing_log.get(severity, logger.info)
        log_fn(
            f"[DQ:pipeline] Dataset '{name}' is missing "
            f"(severity={severity})"
        )

    # Validate each collected dataset
    for name, dataset in datasets.items():
        if dataset is None:
            continue
        dataset_report = validate_dataset(dataset, name, (previous or {}).get(name))
        report.dataset_reports.append(dataset_report)

    _check_price_agreement(datasets, report.dataset_reports)

    # Log overall summary
    status = report.status
    total_issues = report.total_issues
    collected = len(report.dataset_reports)
    missing = len(report.missing_datasets)

    logger.info(
        f"[DQ:pipeline] Quality report: status={status}, "
        f"datasets={collected} collected / {missing} missing, "
        f"issues={total_issues}"
    )

    return report
