"""
Base Collector Class for Energy Data Hub
-----------------------------------------
Provides abstract base class for all data collectors with built-in retry logic,
error handling, structured logging, and data validation.

File: collectors/base.py
Created: 2025-10-25
Author: Energy Data Hub Project

Description:
    Abstract base class that all data collectors (energy prices, weather, etc.)
    inherit from. Provides common functionality:
    - Automatic retry with exponential backoff
    - Structured logging with correlation IDs
    - Data validation and normalization
    - Error handling and reporting
    - Performance metrics

Usage:
    from collectors.base import BaseCollector, RetryConfig
    from datetime import datetime

    class MyCollector(BaseCollector):
        def _fetch_raw_data(self, start_time, end_time):
            # Implement API call
            return api_response

        def _parse_response(self, raw_data, start_time, end_time):
            # Parse API response to dict
            return {'timestamp': value, ...}

    collector = MyCollector(name='MyAPI', retry_config=RetryConfig(max_attempts=3))
    data = await collector.collect(start_time, end_time)
"""

import asyncio
import copy
import logging
import time
from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from datetime import datetime
from typing import Dict, Optional, Any, List
from enum import Enum
import uuid

from collectors._host_breaker import get_host_breaker
from utils.data_types import EnhancedDataSet
from utils.timezone_helpers import normalize_timestamp_to_amsterdam


class CollectorStatus(Enum):
    """Status of a data collection attempt."""
    SUCCESS = "success"
    FAILED = "failed"
    PARTIAL = "partial"  # Some data retrieved but incomplete
    SKIPPED = "skipped"
    NO_DATA = "no_data"  # API responded OK but published no data for the window


class NonRetryableError(Exception):
    """
    Raised by a collector to signal that the failure is permanent for the
    current request (issue #25). `BaseCollector._retry_with_backoff`
    recognises this and re-raises immediately instead of burning further
    retry attempts.

    Use for:
      - HTTP 4xx-class errors that won't change on retry (422 Unprocessable
        Entity, 400 Bad Request, 401 Unauthorized, 403 Forbidden, 404 Not
        Found) — these usually mean "data not available for this window"
        or "you're not allowed to ask".
      - Validation errors discovered before the API call where retrying
        the same input is pointless.

    Do NOT use for:
      - 5xx (server errors), 429 (rate-limited), timeouts, connection
        resets — these are transient and may succeed on retry. Let them
        propagate as their native exception types.
    """
    pass


class UpstreamNoDataError(NonRetryableError):
    """
    Raised by a collector when the upstream API responded successfully but
    published *no data* for the requested window (e.g. ENTSO-E returning a
    "no matching data" acknowledgement / entsoe-py's NoMatchingDataError).

    This is distinct from a genuine collector/service failure: the source is
    healthy, it simply has nothing for these dates yet. As a NonRetryableError
    it fast-fails (no backoff burn — retrying the same window won't conjure
    data). `collect()` records it via `CollectorStatus.NO_DATA` and the
    `last_run_no_upstream_data` flag, and does NOT trip the circuit breaker.
    The orchestrator uses the flag to skip pointless retry rounds and to keep
    publishing the healthy feeds instead of failing the whole run. See #38
    (the 2026-06-30 ENTSO-E NL+DE day-ahead outage that motivated this).
    """
    pass


@dataclass
class RetryConfig:
    """Configuration for retry behavior."""
    max_attempts: int = 3
    initial_delay: float = 1.0  # seconds
    max_delay: float = 60.0  # seconds
    exponential_base: float = 2.0
    jitter: bool = True  # Add randomness to prevent thundering herd


@dataclass
class CircuitBreakerConfig:
    """Configuration for circuit breaker pattern."""
    failure_threshold: int = 5  # Number of consecutive failures before opening
    success_threshold: int = 2  # Number of consecutive successes to close circuit
    timeout: float = 60.0  # Seconds to wait before attempting again (half-open state)
    enabled: bool = True  # Enable/disable circuit breaker


class CircuitState(Enum):
    """Circuit breaker states."""
    CLOSED = "closed"  # Normal operation
    OPEN = "open"  # Failures detected, blocking requests
    HALF_OPEN = "half_open"  # Testing if service recovered


@dataclass
class CircuitBreakerState:
    """Runtime state of circuit breaker."""
    state: CircuitState = CircuitState.CLOSED
    failure_count: int = 0
    success_count: int = 0
    last_failure_time: Optional[datetime] = None
    last_state_change: datetime = field(default_factory=datetime.now)


@dataclass
class CollectionMetrics:
    """Metrics from a data collection attempt."""
    collection_id: str
    collector_name: str
    start_time: datetime
    end_time: datetime
    duration_seconds: float
    status: CollectorStatus
    attempt_count: int
    data_points_collected: int
    errors: List[str] = field(default_factory=list)
    warnings: List[str] = field(default_factory=list)


class BaseCollector(ABC):
    """
    Abstract base class for all data collectors.

    Provides common functionality:
    - Retry logic with exponential backoff
    - Circuit breaker pattern (prevents cascading failures)
    - Structured logging
    - Error handling
    - Data validation
    - Performance metrics
    """

    def __init__(
        self,
        name: str,
        data_type: str,
        source: str,
        units: str,
        retry_config: Optional[RetryConfig] = None,
        circuit_breaker_config: Optional[CircuitBreakerConfig] = None,
        logger: Optional[logging.Logger] = None,
        host_breaker_key: Optional[str] = None
    ):
        """
        Initialize base collector.

        Args:
            name: Collector name (e.g., "ElspotCollector")
            data_type: Type of data (e.g., "energy_price", "weather")
            source: Data source name (e.g., "Nord Pool API")
            units: Data units (e.g., "EUR/MWh")
            retry_config: Retry configuration
            circuit_breaker_config: Circuit breaker configuration
            logger: Logger instance (creates new if None)
            host_breaker_key: Host to share a process-wide circuit breaker on
                (e.g. "web-api.tp.entsoe.eu"). Opt-in: when None, sub-request
                behaviour is exactly as before. Set it when several collector
                instances hit the SAME host, because the per-instance breaker
                above cannot see a host-wide outage — see
                `collectors/_host_breaker.py` and issue #52.
        """
        self.name = name
        self.data_type = data_type
        self.source = source
        self.units = units
        self.retry_config = retry_config or RetryConfig()
        self.circuit_breaker_config = circuit_breaker_config or CircuitBreakerConfig()
        self.logger = logger or logging.getLogger(f"collectors.{name}")

        # Host shared with sibling collector instances, if any. Consulted per
        # sub-request in `_retry_single`; None disables the shared breaker.
        self.host_breaker_key = host_breaker_key

        # Metrics tracking
        self._metrics_history: List[CollectionMetrics] = []

        # Circuit breaker state
        self._circuit_breaker = CircuitBreakerState()

        # Structured per-run quality signals. Populated via `_add_quality_issue`
        # by subclasses (typically inside `_validate_data` or a wrapping
        # step). Reset at the top of every `collect()` invocation so a
        # stale signal from a prior run cannot leak into a later
        # successful one. Surfaced via `metadata['collector_quality_issues']`
        # — see `collect()` for the deepcopy injection. This is the single
        # registry that both Luchtmeetnet station-completeness (issue #12)
        # and EntsoeHydro per-zone completeness (issue #29) feed into so
        # the pipeline DQ gate's worst-case-wins ladder sees them uniformly.
        # Refactoring-guide H1 finding consolidated the two prior dialects.
        self._collector_quality_issues: List[Dict[str, Any]] = []
        # Why the last collect() failed (status + scrubbed body), None on success.
        self.last_error: Optional[Dict[str, Any]] = None

        # Set True by collect() when the most recent run failed with an
        # UpstreamNoDataError (source healthy, but no data for the window).
        # Read by the orchestrator to distinguish "upstream gap" from
        # "collector broke" — see UpstreamNoDataError. Reset at the top of
        # every collect(). Use one collector instance per logical feed if you
        # read this after concurrent collect() calls (the flag is per-instance).
        self.last_run_no_upstream_data: bool = False

    @abstractmethod
    async def _fetch_raw_data(
        self,
        start_time: datetime,
        end_time: datetime,
        **kwargs
    ) -> Any:
        """
        Fetch raw data from API.

        This method must be implemented by subclasses.

        Args:
            start_time: Start of time range
            end_time: End of time range
            **kwargs: Additional parameters specific to the API

        Returns:
            Raw API response (format depends on API)

        Raises:
            Exception: Any error during API call
        """
        pass

    @abstractmethod
    def _parse_response(
        self,
        raw_data: Any,
        start_time: datetime,
        end_time: datetime
    ) -> Dict[str, float]:
        """
        Parse raw API response to standardized format.

        This method must be implemented by subclasses.

        Args:
            raw_data: Raw API response from _fetch_raw_data()
            start_time: Start of time range (for context)
            end_time: End of time range (for context)

        Returns:
            Dict mapping ISO timestamp strings to values
            Example: {'2025-10-25T12:00:00+02:00': 100.5}

        Raises:
            ValueError: If data cannot be parsed
        """
        pass

    def _add_quality_issue(
        self,
        check_name: str,
        severity: str,
        message: str,
        details: Optional[Dict[str, Any]] = None,
    ) -> None:
        """
        Add a structured quality signal for this run.

        Surfaced via `metadata['collector_quality_issues']` after `collect()`
        finishes (deepcopied so callers cannot mutate the collector's state
        through nested `details`). The pipeline DQ gate
        (`utils/data_quality.py::validate_dataset`) consults this list to
        promote dataset status to the requested severity.

        Args:
            check_name: Identifier for the check (e.g. 'station_completeness',
                'completeness_per_zone'). Surfaced as-is in the report.
            severity: 'info' | 'warning' | 'error' | 'critical'. Matches
                `utils.data_quality.Severity` values.
            message: Operator-facing summary.
            details: Optional structured payload for downstream consumers.
                Will be deep-copied at emit time.
        """
        self._collector_quality_issues.append({
            'check_name': check_name,
            'severity': severity,
            'message': message,
            'details': details or {},
        })

    def _note_failure(self, error: Optional[BaseException]) -> None:
        """Set `last_error` for a failed collect(); None = circuit breaker open.
        A collect() override must call this too (TennetCollector does)."""
        if error is None:
            self.last_error = {'error_type': 'CircuitBreakerOpen', 'http_status': None}
            return
        try:  # runs inside collect()'s except: it must never raise out of it
            from collectors._http_classifier import describe_http_error  # circular at top level
            self.last_error = describe_http_error(error)
        except Exception:
            self.last_error = {'error_type': type(error).__name__, 'http_status': None}

    def _record_swallowed_error(
        self, scope: str, error: BaseException, severity: str = 'warning'
    ) -> None:
        """Record a sub-request error the collector catches and carries on past.

        A caught-and-logged error used to leave the published feed short with
        no trace in the quality report (NED per-type, GIE/EnergyZero per-day).
        This files a `partial_fetch_failed` issue carrying the HTTP status and a
        scrubbed body excerpt, so the persistent-issue streak can see it recur.
        `scope` names what was lost (e.g. 'wind_offshore forecast').
        """
        try:  # called from except blocks: never let the record itself raise
            from collectors._http_classifier import describe_http_error
            detail = describe_http_error(error)
        except Exception:
            detail = {'error_type': type(error).__name__, 'http_status': None}
        status = f" HTTP {detail['http_status']}" if detail.get('http_status') else ''
        self._add_quality_issue(
            check_name='partial_fetch_failed',
            severity=severity,
            message=f"{self.name}: {scope} failed ({detail['error_type']}{status}); published without it",
            details={'scope': scope, **detail},
        )

    def _reset_quality_issues(self) -> None:
        """
        Clear any accumulated quality signals.

        Auto-called at the top of every `collect()` so subclasses don't have
        to remember. Subclasses MAY also call this explicitly when their
        tests drive `_validate_data` directly without going through `collect()`.
        """
        self._collector_quality_issues = []
        self.last_error = None

    def _get_metadata(self, start_time: datetime, end_time: datetime) -> Dict[str, Any]:
        """
        Get metadata for the dataset.

        Can be overridden by subclasses to add custom metadata. Note: do
        NOT manually inject `collector_quality_issues` here — `collect()`
        does it automatically after `_get_metadata` returns, so the deep-
        copy + non-empty-guard happens in one place.

        Args:
            start_time: Start of time range
            end_time: End of time range

        Returns:
            Metadata dictionary
        """
        return {
            'data_type': self.data_type,
            'source': self.source,
            'units': self.units,
            'start_time': start_time.isoformat(),
            'end_time': end_time.isoformat(),
            'collector': self.name
        }

    def _normalize_timestamps(
        self,
        data: Dict[str, float]
    ) -> Dict[str, float]:
        """
        Normalize all timestamps to Amsterdam timezone.

        Args:
            data: Dict with timestamp strings as keys

        Returns:
            Dict with normalized timestamp strings
        """
        normalized = {}

        for timestamp_str, value in data.items():
            try:
                # Parse the timestamp
                dt = datetime.fromisoformat(timestamp_str.replace('Z', '+00:00'))

                # Normalize to Amsterdam
                normalized_dt = normalize_timestamp_to_amsterdam(dt)

                # Use ISO format as key
                normalized[normalized_dt.isoformat()] = value

            except Exception as e:
                self.logger.warning(
                    f"Failed to normalize timestamp '{timestamp_str}': {e}. Keeping original."
                )
                normalized[timestamp_str] = value

        return normalized

    def _validate_data(
        self,
        data: Dict[str, float],
        start_time: datetime,
        end_time: datetime
    ) -> tuple[bool, List[str]]:
        """
        Validate collected data.

        Args:
            data: Collected data dictionary
            start_time: Expected start time
            end_time: Expected end time

        Returns:
            (is_valid, list of warnings)
        """
        warnings = []

        # Check if data is empty
        if not data:
            warnings.append("No data points collected")
            return False, warnings

        # Check for None values
        none_count = sum(1 for v in data.values() if v is None)
        if none_count > 0:
            warnings.append(f"{none_count} data points have None values")

        # Check data point count
        if len(data) < 2:
            warnings.append(f"Only {len(data)} data points collected (expected more)")

        # Check for timezone issues
        from utils.timezone_helpers import validate_timestamp_format
        malformed = [ts for ts in data.keys() if not validate_timestamp_format(ts)]
        if malformed:
            warnings.append(f"Found {len(malformed)} malformed timestamps")
            for ts in malformed[:3]:  # Show first 3
                warnings.append(f"  Malformed: {ts}")

        return len(warnings) == 0, warnings

    async def _retry_with_backoff(
        self,
        func,
        *args,
        **kwargs
    ) -> Any:
        """
        Execute function with retry and exponential backoff.

        Args:
            func: Async function to execute
            *args: Positional arguments for func
            **kwargs: Keyword arguments for func

        Returns:
            Result from func

        Raises:
            Exception: Last exception if all retries fail
        """
        last_exception = None
        delay = self.retry_config.initial_delay
        # Issues a failed attempt recorded (e.g. via _record_swallowed_error
        # inside _fetch_raw_data) must not outlive it: each attempt starts
        # from the issues that existed before the first one.
        issues_mark = len(self._collector_quality_issues)

        for attempt in range(1, self.retry_config.max_attempts + 1):
            del self._collector_quality_issues[issues_mark:]
            try:
                self.logger.debug(f"Attempt {attempt}/{self.retry_config.max_attempts}")
                return await func(*args, **kwargs)

            except NonRetryableError as e:
                # Permanent failure for this request — don't burn further
                # attempts. Subclasses raise this when they classify an
                # error (e.g. HTTP 422) as non-transient (issue #25).
                # UpstreamNoDataError is a benign sub-type ("source healthy,
                # no data for the window", #38) — log it at WARNING so it
                # doesn't masquerade as an error in operator alerting.
                log = (
                    self.logger.warning
                    if isinstance(e, UpstreamNoDataError)
                    else self.logger.error
                )
                log(
                    f"Attempt {attempt} stopped (permanent, not retrying): "
                    f"{type(e).__name__}: {e}"
                )
                raise

            except Exception as e:
                last_exception = e
                self.logger.warning(
                    f"Attempt {attempt} failed: {type(e).__name__}: {e}"
                )

                # Don't sleep after last attempt
                if attempt < self.retry_config.max_attempts:
                    # Calculate backoff delay
                    backoff_delay = min(
                        delay * (self.retry_config.exponential_base ** (attempt - 1)),
                        self.retry_config.max_delay
                    )

                    # Add jitter to prevent thundering herd
                    if self.retry_config.jitter:
                        import random
                        backoff_delay *= (0.5 + random.random() * 0.5)

                    self.logger.info(f"Retrying in {backoff_delay:.2f} seconds...")
                    await asyncio.sleep(backoff_delay)

        # All retries exhausted
        self.logger.error(
            f"All {self.retry_config.max_attempts} attempts failed. "
            f"Last error: {type(last_exception).__name__}: {last_exception}"
        )
        raise last_exception

    async def _retry_single(
        self,
        func,
        *args,
        max_attempts: int = 3,
        initial_delay: float = 2.0,
        non_host_exceptions: tuple = (),
        **kwargs
    ) -> Any:
        """
        Retry a single sub-request (e.g. one border, one country) with backoff.

        Unlike _retry_with_backoff which wraps the entire _fetch_raw_data call,
        this is for retrying individual API calls within a loop. Returns None
        instead of raising on final failure, so the caller can continue with
        other items.

        Args:
            func: Callable to execute (sync or async)
            *args: Positional arguments for func
            max_attempts: Number of retry attempts
            initial_delay: Initial backoff delay in seconds
            non_host_exceptions: Exception classes meaning "the source
                answered correctly and simply has no data for this window"
                (e.g. entsoe-py's NoMatchingDataError). Treated exactly like
                NonRetryableError: stop immediately, and never count toward
                the shared host breaker. Without this a routinely-empty zone
                would look identical to a dead host — see
                `collectors/_entsoe_shared.ENTSOE_BENIGN_EXCEPTIONS`.
            **kwargs: Keyword arguments for func

        Returns:
            Result from func, or None if all attempts fail, or None without
            attempting anything if this collector shares a host whose breaker
            is currently open (issue #52).
        """
        import random

        breaker = (
            get_host_breaker(self.host_breaker_key)
            if self.host_breaker_key else None
        )

        # A permanent 4xx for one query says nothing about the host's health,
        # so it must not count toward the shared breaker. Track whether any
        # attempt failed for a reason that DOES implicate the host.
        host_failure_seen = False
        last_exception = None
        suppressed = False

        for attempt in range(1, max_attempts + 1):
            if breaker is not None and not breaker.allow():
                suppressed = True
                self.logger.warning(
                    f"Skipping sub-request: shared circuit breaker for "
                    f"{self.host_breaker_key} is open. This item will be "
                    "reported as undelivered."
                )
                # `break`, not `return`: a probe that failed on attempt 1 and
                # is refused on attempt 2 must still reach `record_failure`
                # below, or the failed-probe branch never runs.
                break
            try:
                if asyncio.iscoroutinefunction(func):
                    result = await func(*args, **kwargs)
                else:
                    loop = asyncio.get_running_loop()
                    result = await loop.run_in_executor(None, lambda: func(*args, **kwargs))
                if breaker is not None:
                    breaker.record_success()
                return result
            except (NonRetryableError,) + tuple(non_host_exceptions) as e:
                # Permanent for THIS request and not a statement about the
                # host: an empty publication window (UpstreamNoDataError, or a
                # source-specific equivalent named in non_host_exceptions) or a
                # 4xx classified by `_http_classifier`. Stop immediately rather
                # than burning the remaining attempts — the same bail-out
                # `_retry_with_backoff` makes (#25) — and leave the shared host
                # breaker untouched, or a healthy host with a few empty zones
                # would trip it (#52 review).
                last_exception = e
                self.logger.info(
                    f"Sub-request stopped (permanent, not retrying): "
                    f"{type(e).__name__}: {e}"
                )
                break
            except Exception as e:
                last_exception = e
                host_failure_seen = True
                if attempt < max_attempts:
                    delay = min(initial_delay * (2 ** (attempt - 1)), 30.0)
                    delay *= (0.5 + random.random() * 0.5)
                    self.logger.info(
                        f"Retry {attempt}/{max_attempts} after {type(e).__name__}, "
                        f"waiting {delay:.1f}s..."
                    )
                    await asyncio.sleep(delay)

        # One exhausted sub-request is one failure for the shared breaker —
        # not one per HTTP attempt. See `collectors/_host_breaker.py`. A
        # sub-request suppressed before any attempt teaches us nothing about
        # the host and is deliberately not recorded.
        if breaker is not None and host_failure_seen:
            breaker.record_failure()

        if not suppressed:
            self.logger.warning(
                f"All {max_attempts} attempts failed: {type(last_exception).__name__}: "
                f"{last_exception}"
            )
        return None

    def _check_circuit_breaker(self) -> bool:
        """
        Check if circuit breaker allows requests.

        Returns:
            True if request should proceed, False if blocked
        """
        if not self.circuit_breaker_config.enabled:
            return True

        now = datetime.now()
        state = self._circuit_breaker.state

        if state == CircuitState.CLOSED:
            # Normal operation
            return True

        elif state == CircuitState.OPEN:
            # Check if timeout has elapsed to move to HALF_OPEN
            if self._circuit_breaker.last_failure_time:
                time_since_failure = (now - self._circuit_breaker.last_failure_time).total_seconds()

                if time_since_failure >= self.circuit_breaker_config.timeout:
                    # Transition to HALF_OPEN to test recovery
                    self._circuit_breaker.state = CircuitState.HALF_OPEN
                    self._circuit_breaker.last_state_change = now
                    self.logger.info(
                        f"Circuit breaker entering HALF_OPEN state (testing recovery)"
                    )
                    return True

            # Circuit still open, block request
            self.logger.warning(
                f"Circuit breaker OPEN - blocking request "
                f"(failed {self._circuit_breaker.failure_count} times)"
            )
            return False

        elif state == CircuitState.HALF_OPEN:
            # Allow limited requests to test recovery
            return True

        return False

    def _record_success(self):
        """Record successful collection for circuit breaker."""
        if not self.circuit_breaker_config.enabled:
            return

        state = self._circuit_breaker.state

        if state == CircuitState.CLOSED:
            # Reset failure count on success
            self._circuit_breaker.failure_count = 0

        elif state == CircuitState.HALF_OPEN:
            # Increment success count
            self._circuit_breaker.success_count += 1

            if self._circuit_breaker.success_count >= self.circuit_breaker_config.success_threshold:
                # Recovered - close circuit
                self._circuit_breaker.state = CircuitState.CLOSED
                self._circuit_breaker.failure_count = 0
                self._circuit_breaker.success_count = 0
                self._circuit_breaker.last_state_change = datetime.now()
                self.logger.info("Circuit breaker CLOSED - service recovered")

    def _record_failure(self):
        """Record failed collection for circuit breaker."""
        if not self.circuit_breaker_config.enabled:
            return

        state = self._circuit_breaker.state

        if state == CircuitState.CLOSED:
            # Increment failure count
            self._circuit_breaker.failure_count += 1

            if self._circuit_breaker.failure_count >= self.circuit_breaker_config.failure_threshold:
                # Open circuit
                self._circuit_breaker.state = CircuitState.OPEN
                self._circuit_breaker.last_failure_time = datetime.now()
                self._circuit_breaker.last_state_change = datetime.now()
                self.logger.warning(
                    f"Circuit breaker OPEN - {self._circuit_breaker.failure_count} consecutive failures"
                )

        elif state == CircuitState.HALF_OPEN:
            # Failure during recovery - reopen circuit
            self._circuit_breaker.state = CircuitState.OPEN
            self._circuit_breaker.failure_count += 1
            self._circuit_breaker.success_count = 0
            self._circuit_breaker.last_failure_time = datetime.now()
            self._circuit_breaker.last_state_change = datetime.now()
            self.logger.warning("Circuit breaker reopened - recovery failed")

        self._circuit_breaker.last_failure_time = datetime.now()

    async def collect(
        self,
        start_time: datetime,
        end_time: datetime,
        **kwargs
    ) -> Optional[EnhancedDataSet]:
        """
        Main collection workflow with retry, validation, and error handling.

        This is the primary method to call. It orchestrates:
        1. Circuit breaker check
        2. Data fetching (with retry)
        3. Response parsing
        4. Timestamp normalization
        5. Data validation
        6. Metrics collection

        Args:
            start_time: Start of time range
            end_time: End of time range
            **kwargs: Additional parameters for the specific collector

        Returns:
            EnhancedDataSet with collected data, or None if failed
        """
        collection_id = str(uuid.uuid4())[:8]
        start_timestamp = time.time()

        # Reset per-run quality signals so a prior run's state cannot leak
        # into this one even if the prior collect() raised before _validate_data.
        self._reset_quality_issues()
        self.last_run_no_upstream_data = False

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
            data_points_collected=0
        )

        try:
            # Step 1: Fetch raw data with retry
            self.logger.debug(f"[{collection_id}] Fetching raw data...")
            raw_data = await self._retry_with_backoff(
                self._fetch_raw_data,
                start_time,
                end_time,
                **kwargs
            )
            metrics.attempt_count = self.retry_config.max_attempts  # Successful after some attempts

            # Step 2: Parse response
            self.logger.debug(f"[{collection_id}] Parsing response...")
            parsed_data = self._parse_response(raw_data, start_time, end_time)

            # Step 3: Normalize timestamps
            self.logger.debug(f"[{collection_id}] Normalizing timestamps...")
            normalized_data = self._normalize_timestamps(parsed_data)

            # Step 4: Validate data
            self.logger.debug(f"[{collection_id}] Validating data...")
            is_valid, warnings = self._validate_data(normalized_data, start_time, end_time)

            for warning in warnings:
                self.logger.warning(f"[{collection_id}] {warning}")
                metrics.warnings.append(warning)

            # Step 5: Create EnhancedDataSet
            metadata = self._get_metadata(start_time, end_time)
            # Auto-inject structured quality signals collected during this
            # run. Deep-copy defends against downstream code mutating the
            # collector's instance state via nested `details` dicts (the
            # PR #20 shallow-copy gotcha). Only added when non-empty so a
            # clean run's metadata stays tidy.
            if self._collector_quality_issues:
                metadata['collector_quality_issues'] = copy.deepcopy(
                    self._collector_quality_issues
                )
            dataset = EnhancedDataSet(
                metadata=metadata,
                data=normalized_data
            )

            # Update metrics
            metrics.data_points_collected = len(normalized_data)
            metrics.status = CollectorStatus.PARTIAL if warnings else CollectorStatus.SUCCESS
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

        except UpstreamNoDataError as e:
            # Source is healthy but published no data for this window. Not a
            # failure of the collector or the service — so we neither trip the
            # circuit breaker nor log an error. The flag lets the orchestrator
            # skip retry rounds and keep publishing the healthy feeds.
            metrics.duration_seconds = time.time() - start_timestamp
            metrics.status = CollectorStatus.NO_DATA
            metrics.warnings.append(f"{type(e).__name__}: {e}")
            self.last_run_no_upstream_data = True

            self.logger.warning(
                f"[{collection_id}] No upstream data after "
                f"{metrics.duration_seconds:.2f}s: {e}"
            )

            self._metrics_history.append(metrics)
            return None

        except Exception as e:
            # Collection failed
            metrics.duration_seconds = time.time() - start_timestamp
            metrics.status = CollectorStatus.FAILED
            metrics.errors.append(f"{type(e).__name__}: {e}")

            self.logger.error(
                f"[{collection_id}] Collection failed after "
                f"{metrics.duration_seconds:.2f}s: {e}"
            )

            self._note_failure(e)

            # Record failure for circuit breaker
            self._record_failure()

            self._metrics_history.append(metrics)
            return None

    def get_metrics(self, limit: int = 10) -> List[CollectionMetrics]:
        """
        Get recent collection metrics.

        Args:
            limit: Maximum number of recent metrics to return

        Returns:
            List of CollectionMetrics, most recent first
        """
        return list(reversed(self._metrics_history[-limit:]))

    def get_success_rate(self) -> float:
        """
        Calculate success rate from metrics history.

        Returns:
            Success rate as float (0.0 to 1.0)
        """
        if not self._metrics_history:
            return 0.0

        successful = sum(
            1 for m in self._metrics_history
            if m.status == CollectorStatus.SUCCESS
        )
        return successful / len(self._metrics_history)
