"""
Unit tests for TennetCollector

Tests the TenneT grid imbalance data collector using the tennet.eu API.
"""
import pytest
from datetime import datetime, timedelta
from zoneinfo import ZoneInfo
from unittest.mock import AsyncMock, MagicMock, patch, Mock
import pandas as pd

from collectors.tennet import TennetCollector
from collectors.base import (
    RetryConfig,
    CircuitBreakerConfig,
    CollectorStatus,
)
from utils.data_types import EnhancedDataSet


# Sample DataFrames for testing (mimicking tenneteu-py responses)
def create_sample_settlement_prices_df():
    """Create sample settlement prices DataFrame with correct structure."""
    # The actual API returns timestamps in the index, not as a column
    timestamps = pd.to_datetime([
        '2025-11-15T00:00:00+01:00',
        '2025-11-15T00:15:00+01:00',
        '2025-11-15T00:30:00+01:00',
        '2025-11-15T00:45:00+01:00',
    ])
    data = {
        'Isp': [1, 2, 3, 4],
        'Currency Unit Name': ['EUR', 'EUR', 'EUR', 'EUR'],
        'Price Measurement Unit Name': ['EUR/MWh', 'EUR/MWh', 'EUR/MWh', 'EUR/MWh'],
        'Incident Reserve Up': [None, None, None, None],
        'Incident Reserve Down': [None, None, None, None],
        'Price Dispatch Up': [50.0, 55.0, 48.0, 90.0],
        'Price Dispatch Down': [47.0, 49.6, 42.0, 80.0],
        'Price Shortage': [48.50, 52.30, 45.00, 85.00],
        'Price Surplus': [48.50, 52.30, 45.00, 85.00],
        'Regulation State': [1, 1, 1, 1],
        'Regulating Condition': ['UP', 'UP', 'UP', 'UP']
    }
    df = pd.DataFrame(data, index=timestamps)
    df.index.name = 'timestamp'
    return df


def create_sample_balance_delta_df():
    """Create sample balance delta DataFrame with correct structure."""
    # The actual API returns timestamps in the index, not as a column
    timestamps = pd.to_datetime([
        '2025-11-15T00:00:00+01:00',
        '2025-11-15T00:15:00+01:00',
        '2025-11-15T00:30:00+01:00',
        '2025-11-15T00:45:00+01:00',
    ])
    data = {
        'Isp': [1, 2, 3, 4],
        'Power In Activated Afrr': [0.0, 0.0, 0.0, 0.0],
        'Power Out Activated Afrr': [0.0, 0.0, 0.0, 0.0],
        'Power In Igcc': [0.0, 50.0, 10.0, 200.0],
        'Power Out Igcc': [45.2, 37.2, 18.5, 50.0],
        'Power In Mfrrda': [0.0, 0.0, 0.0, 0.0],
        'Power Out Mfrrda': [0.0, 0.0, 0.0, 0.0],
        'Highest Upward Regulation Price': [100.0, 100.0, 100.0, 100.0],
        'Lowest Downward Regulation Price': [10.0, 10.0, 10.0, 10.0],
        'Mid Price': [55.0, 55.0, 55.0, 55.0],
        'Picasso Contribution Power In': [0.0, 0.0, 0.0, 0.0],
        'Picasso Contribution Power Out': [0.0, 0.0, 0.0, 0.0]
    }
    df = pd.DataFrame(data, index=timestamps)
    df.index.name = 'timestamp'
    return df


class TestTennetCollector:
    """Tests for TennetCollector class."""

    @pytest.mark.unit
    def test_initialization(self):
        """Test TenneT collector initialization."""
        collector = TennetCollector(api_key="test_api_key")

        assert collector.name == "TennetCollector"
        assert collector.data_type == "grid_imbalance"
        assert collector.source == "TenneT TSO (tennet.eu API)"
        assert collector.units == "MW"
        assert collector.api_key == "test_api_key"

    @pytest.mark.unit
    def test_parse_dataframe_success(self):
        """Test successful DataFrame parsing."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        raw_data = {
            'settlement_prices': create_sample_settlement_prices_df(),
            'balance_delta': create_sample_balance_delta_df()
        }

        parsed = collector._parse_response(raw_data, start, end)

        assert len(parsed) == 4
        assert '2025-11-15T00:00:00+01:00' in parsed
        # Price Shortage and Price Surplus are averaged
        assert parsed['2025-11-15T00:00:00+01:00']['imbalance_price'] == 48.50
        # Balance delta = Power In Igcc - Power Out Igcc = 0.0 - 45.2 = -45.2
        assert parsed['2025-11-15T00:00:00+01:00']['balance_delta'] == -45.2
        assert parsed['2025-11-15T00:00:00+01:00']['direction'] == 'long'  # negative = long

    @pytest.mark.unit
    def test_parse_direction_calculation(self):
        """Test that direction is calculated correctly from balance delta sign."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        raw_data = {
            'settlement_prices': create_sample_settlement_prices_df(),
            'balance_delta': create_sample_balance_delta_df()
        }

        parsed = collector._parse_response(raw_data, start, end)

        # Negative balance delta should be 'long' (oversupply)
        assert parsed['2025-11-15T00:00:00+01:00']['balance_delta'] == pytest.approx(-45.2)
        assert parsed['2025-11-15T00:00:00+01:00']['direction'] == 'long'

        # Positive balance delta should be 'short' (undersupply)
        assert parsed['2025-11-15T00:15:00+01:00']['balance_delta'] == pytest.approx(12.8)
        assert parsed['2025-11-15T00:15:00+01:00']['direction'] == 'short'

    @pytest.mark.unit
    def test_parse_empty_dataframe(self):
        """Test parsing with empty settlement prices DataFrame."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        raw_data = {
            'settlement_prices': pd.DataFrame(),
            'balance_delta': pd.DataFrame()
        }

        # Should raise ValueError for empty data
        with pytest.raises(ValueError, match="No settlement prices data received"):
            collector._parse_response(raw_data, start, end)

    @pytest.mark.unit
    def test_create_dataset_structure(self):
        """Test that dataset is created with correct structure."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        # Sample parsed data
        parsed_data = {
            '2025-11-15T00:00:00+01:00': {
                'imbalance_price': 48.50,
                'balance_delta': -45.2,
                'direction': 'long'
            },
            '2025-11-15T00:15:00+01:00': {
                'imbalance_price': 52.30,
                'balance_delta': 12.8,
                'direction': 'short'
            }
        }

        dataset = collector._create_dataset(parsed_data, start, end)

        assert isinstance(dataset, EnhancedDataSet)
        assert dataset.metadata['data_type'] == 'grid_imbalance'
        assert dataset.metadata['source'] == 'TenneT TSO (tennet.eu API)'
        assert dataset.metadata['country'] == 'NL'
        assert dataset.metadata['data_points'] == 2
        assert dataset.metadata['api_version'] == 'tennet.eu v1'

        # Check data structure
        assert 'imbalance_price' in dataset.data
        assert 'balance_delta' in dataset.data
        assert 'direction' in dataset.data

        # Check values
        assert dataset.data['imbalance_price']['2025-11-15T00:00:00+01:00'] == 48.50
        assert dataset.data['balance_delta']['2025-11-15T00:00:00+01:00'] == -45.2
        assert dataset.data['direction']['2025-11-15T00:00:00+01:00'] == 'long'

    @pytest.mark.unit
    def test_normalize_timestamps(self):
        """Test timestamp normalization."""
        collector = TennetCollector(api_key="test_api_key")

        # Data with UTC timestamps
        data = {
            '2025-11-15T00:00:00+00:00': {
                'imbalance_price': 48.50,
                'balance_delta': -45.2,
                'direction': 'long'
            }
        }

        normalized = collector._normalize_timestamps(data)

        # Should be converted to Amsterdam time (UTC+1 or UTC+2)
        timestamps = list(normalized.keys())
        assert len(timestamps) == 1
        # UTC 00:00 should be either 01:00+01:00 or 02:00+02:00 depending on DST
        assert '01:00:00+01:00' in timestamps[0] or '01:00:00+01:00' in timestamps[0]

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_fetch_raw_data_with_mocked_client(self):
        """Test that fetch_raw_data calls the correct client methods."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 16, 23, 59, tzinfo=amsterdam_tz)

        # Mock the TenneTeuClient methods
        settlement_df = create_sample_settlement_prices_df()
        balance_df = create_sample_balance_delta_df()

        collector.client.query_settlement_prices = Mock(return_value=settlement_df)
        collector.client.query_balance_delta = Mock(return_value=balance_df)

        result = await collector._fetch_raw_data(start, end)

        # Verify client methods were called
        collector.client.query_settlement_prices.assert_called_once()
        # One call per 4-hour window: TenneT refuses longer ones (HTTP 422,
        # measured 2026-12-12). 00:00 -> 23:59 next day = 12 windows.
        # (Was assert_called_once, Jeroen approved the change 2026-12-12.)
        assert collector.client.query_balance_delta.call_count == 12

        # Check result
        assert 'settlement_prices' in result
        assert 'balance_delta' in result
        assert len(result['settlement_prices']) == 4
        assert len(result['balance_delta']) == 4

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_collect_success(self):
        """Test successful end-to-end collection."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        # Mock the fetch method to return sample DataFrames
        async def mock_fetch(*args, **kwargs):
            return {
                'settlement_prices': create_sample_settlement_prices_df(),
                'balance_delta': create_sample_balance_delta_df()
            }

        collector._fetch_raw_data = mock_fetch

        result = await collector.collect(start, end)

        assert result is not None
        assert isinstance(result, EnhancedDataSet)
        assert result.metadata['data_points'] == 4

        # Check data structure
        assert 'imbalance_price' in result.data
        assert 'balance_delta' in result.data
        assert 'direction' in result.data

        # Check metrics
        metrics = collector.get_metrics(limit=1)
        assert len(metrics) == 1
        assert metrics[0].status == CollectorStatus.SUCCESS
        assert metrics[0].data_points_collected == 4

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_collect_retry_on_failure(self):
        """Test retry mechanism on transient failures."""
        collector = TennetCollector(
            api_key="test_api_key",
            retry_config=RetryConfig(
                max_attempts=3,
                initial_delay=0.01,  # Fast for testing
                exponential_base=2.0
            )
        )

        attempts = 0

        async def mock_fetch_with_failure(*args, **kwargs):
            nonlocal attempts
            attempts += 1
            if attempts < 2:
                raise ConnectionError("Temporary connection error")
            return {
                'settlement_prices': create_sample_settlement_prices_df(),
                'balance_delta': create_sample_balance_delta_df()
            }

        collector._fetch_raw_data = mock_fetch_with_failure

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        result = await collector.collect(start, end)

        assert result is not None
        assert attempts == 2  # Failed once, succeeded on retry

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_collect_failure(self):
        """Test collection failure after all retries exhausted."""
        collector = TennetCollector(
            api_key="test_api_key",
            retry_config=RetryConfig(
                max_attempts=2,
                initial_delay=0.01
            )
        )

        async def mock_fetch_always_fails(*args, **kwargs):
            raise ConnectionError("API unavailable")

        collector._fetch_raw_data = mock_fetch_always_fails

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        result = await collector.collect(start, end)

        assert result is None  # Should fail

        # Check metrics
        metrics = collector.get_metrics(limit=1)
        assert len(metrics) == 1
        assert metrics[0].status == CollectorStatus.FAILED

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_circuit_breaker_activation(self):
        """Test circuit breaker opens after consecutive failures."""
        collector = TennetCollector(
            api_key="test_api_key",
            retry_config=RetryConfig(max_attempts=1, initial_delay=0.01),
            circuit_breaker_config=CircuitBreakerConfig(
                failure_threshold=2,
                enabled=True
            )
        )

        async def mock_fetch_always_fails(*args, **kwargs):
            raise ConnectionError("API unavailable")

        collector._fetch_raw_data = mock_fetch_always_fails

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        # First failure
        result1 = await collector.collect(start, end)
        assert result1 is None

        # Second failure - should open circuit
        result2 = await collector.collect(start, end)
        assert result2 is None

        # Third attempt - should be blocked by open circuit
        result3 = await collector.collect(start, end)
        assert result3 is None

        # Circuit breaker should be OPEN
        assert collector._circuit_breaker.state.value == "open"

    @pytest.mark.unit
    def test_metadata_includes_custom_fields(self):
        """Test that TenneT-specific metadata is included."""
        collector = TennetCollector(api_key="test_api_key")

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2025, 11, 15, 0, 0, tzinfo=amsterdam_tz)
        end = datetime(2025, 11, 15, 23, 59, tzinfo=amsterdam_tz)

        metadata = collector._get_metadata(start, end)

        assert metadata['country_code'] == 'NL'
        assert metadata['market'] == 'transmission'
        assert metadata['resolution'] == 'PTU (15 minutes)'
        assert 'data_fields' in metadata
        assert 'imbalance_price' in metadata['data_fields']
        assert 'balance_delta' in metadata['data_fields']
        assert 'direction' in metadata['data_fields']
        assert metadata['api_version'] == 'tennet.eu v1'


class TestTennetHttpClassifier:
    """Issue #25: HTTP-status classification so a 422→422→429 cascade
    doesn't burn the retry budget on a permanent error."""

    def _http_error_with_status(self, status: int) -> Exception:
        """Build an exception with .response.status_code (mirrors requests)."""
        exc = Exception(f"{status} Client Error: Unknown for url: ...")
        exc.response = MagicMock(status_code=status)
        return exc

    @pytest.mark.unit
    def test_extract_http_status_from_response_attr(self):
        from collectors.tennet import _extract_http_status
        assert _extract_http_status(self._http_error_with_status(422)) == 422
        assert _extract_http_status(self._http_error_with_status(500)) == 500

    @pytest.mark.unit
    def test_extract_http_status_returns_none_when_unknown(self):
        from collectors.tennet import _extract_http_status
        # Plain exception with no status info
        assert _extract_http_status(ValueError("nothing here")) is None

    @pytest.mark.unit
    def test_extract_http_status_from_status_attr(self):
        """Some libraries set .status directly (aiohttp.ClientResponseError)."""
        from collectors.tennet import _extract_http_status
        exc = Exception("xxx")
        exc.status = 422
        assert _extract_http_status(exc) == 422

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_422_raises_non_retryable(self):
        """HTTP 422 from TenneT → NonRetryableError (bypasses retry loop)."""
        from collectors.base import NonRetryableError
        collector = TennetCollector(api_key="test_api_key")

        with patch.object(
            collector.client, 'query_settlement_prices',
            side_effect=self._http_error_with_status(422),
        ):
            amsterdam_tz = ZoneInfo('Europe/Amsterdam')
            start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
            end = start + timedelta(days=1)

            with pytest.raises(NonRetryableError, match="HTTP 422"):
                await collector._fetch_raw_data(start, end)

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_429_does_not_raise_non_retryable(self):
        """HTTP 429 (rate-limit) is transient — must propagate as-is so
        BaseCollector retries with backoff."""
        from collectors.base import NonRetryableError
        collector = TennetCollector(api_key="test_api_key")

        raised = self._http_error_with_status(429)
        with patch.object(
            collector.client, 'query_settlement_prices',
            side_effect=raised,
        ):
            amsterdam_tz = ZoneInfo('Europe/Amsterdam')
            start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
            end = start + timedelta(days=1)

            # The original exception propagates — not wrapped in NonRetryableError.
            with pytest.raises(Exception) as exc_info:
                await collector._fetch_raw_data(start, end)
            assert not isinstance(exc_info.value, NonRetryableError)

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_5xx_does_not_raise_non_retryable(self):
        """HTTP 500/502/503 are transient server errors → still retried."""
        from collectors.base import NonRetryableError
        collector = TennetCollector(api_key="test_api_key")

        for status in (500, 502, 503, 504):
            with patch.object(
                collector.client, 'query_settlement_prices',
                side_effect=self._http_error_with_status(status),
            ):
                amsterdam_tz = ZoneInfo('Europe/Amsterdam')
                start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
                end = start + timedelta(days=1)
                with pytest.raises(Exception) as exc_info:
                    await collector._fetch_raw_data(start, end)
                assert not isinstance(exc_info.value, NonRetryableError), (
                    f"HTTP {status} should NOT be classified as non-retryable"
                )

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_422_via_collect_skips_retry_loop(self):
        """End-to-end: collect() with a 422 makes ONE API call, not three.

        Before this fix the 422→422→429 cascade burned all three attempts
        in ~5 seconds. After: bail out on the first 422.
        """
        collector = TennetCollector(
            api_key="test_api_key",
            retry_config=RetryConfig(max_attempts=3, initial_delay=0.01),
        )

        call_count = 0

        def counting_422(*args, **kwargs):
            nonlocal call_count
            call_count += 1
            raise self._http_error_with_status(422)

        with patch.object(
            collector.client, 'query_settlement_prices',
            side_effect=counting_422,
        ):
            amsterdam_tz = ZoneInfo('Europe/Amsterdam')
            start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
            end = start + timedelta(days=1)

            result = await collector.collect(start, end)

            assert result is None  # Collection failed
            assert call_count == 1, (
                f"Expected exactly 1 call (bail out on 422), got {call_count}. "
                "The retry loop is still burning attempts on a permanent error."
            )


class TestTennetBalanceDeltaSplit:
    """Issue #25 root-cause follow-up (2026-06-08 probe): TenneT retired
    the `balance-delta` endpoint without updating the tenneteu-py library;
    it now returns HTTP 404 for every window. Previously the 404
    propagated up and took the working settlement_prices payload down
    with it — that's why `grid_imbalance` was silently absent. The split
    `_fetch_one_endpoint` helper keeps settlement_prices flowing while
    balance_delta degrades gracefully and emits a synthesis signal."""

    def _http_error_with_status(self, status: int) -> Exception:
        exc = Exception(f"{status} Client Error: Unknown for url: ...")
        exc.response = MagicMock(status_code=status)
        return exc

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_404_does_not_block_settlement_prices(self):
        """The whole point of the split: a permanent balance_delta error
        does not kill the run; settlement_prices still propagates."""
        collector = TennetCollector(api_key="test_api_key")
        settlement_df = create_sample_settlement_prices_df()

        collector.client.query_settlement_prices = Mock(return_value=settlement_df)
        collector.client.query_balance_delta = Mock(
            side_effect=self._http_error_with_status(404)
        )

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
        end = start + timedelta(days=1)

        result = await collector._fetch_raw_data(start, end)

        assert result['settlement_prices'] is settlement_df
        assert result['balance_delta'] is None
        # Synthesised marker recorded for the metadata stamp
        assert collector._last_balance_delta_status == 'synthesised'
        # Quality signal emitted so Augur can tell synthesis from real balance
        issues = collector._collector_quality_issues
        assert len(issues) == 1
        assert issues[0]['check_name'] == 'balance_delta_synthesised'
        assert issues[0]['severity'] == 'warning'

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_successful_balance_delta_marks_complete(self):
        """When both endpoints succeed, the marker is 'complete' and NO
        synthesis warning is emitted."""
        collector = TennetCollector(api_key="test_api_key")
        settlement_df = create_sample_settlement_prices_df()
        balance_df = create_sample_balance_delta_df()

        collector.client.query_settlement_prices = Mock(return_value=settlement_df)
        collector.client.query_balance_delta = Mock(return_value=balance_df)

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
        end = start + timedelta(days=1)

        await collector._fetch_raw_data(start, end)

        assert collector._last_balance_delta_status == 'complete'
        # No synthesised signal on a clean run
        assert not any(
            issue['check_name'] == 'balance_delta_synthesised'
            for issue in collector._collector_quality_issues
        )

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_metadata_stamps_balance_delta_status(self):
        """The metadata envelope must carry `balance_delta_status` so a
        downstream consumer can distinguish synthesised zeros from a
        genuinely balanced grid (security audit H1)."""
        collector = TennetCollector(api_key="test_api_key")
        collector._last_balance_delta_status = 'synthesised'

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
        end = start + timedelta(days=1)

        meta = collector._get_metadata(start, end)
        assert meta['balance_delta_status'] == 'synthesised'

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_published_dataset_carries_balance_delta_status(self):
        """REGRESSION for the 2026-06-08 18:46 dispatched-run finding:
        TenneT overrides `collect()` and uses `_create_dataset` instead
        of `_get_metadata`. Earlier the override built its own metadata
        from scratch, so `balance_delta_status` was added to
        _get_metadata but never reached the published file. Verify the
        dataset that comes out of collect() carries the marker."""
        collector = TennetCollector(api_key="test_api_key")
        settlement_df = create_sample_settlement_prices_df()

        collector.client.query_settlement_prices = Mock(return_value=settlement_df)
        collector.client.query_balance_delta = Mock(
            side_effect=self._http_error_with_status(422)
        )

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
        end = start + timedelta(days=1)
        dataset = await collector.collect(start, end)

        assert dataset is not None
        assert dataset.metadata.get('balance_delta_status') == 'synthesised'
        # Quality issue must also surface in the published metadata
        # (silent-quality-gate-skip pattern caught: _add_quality_issue
        # populated the instance state, but the custom collect()
        # override was skipping the auto-inject before this fix).
        issues = dataset.metadata.get('collector_quality_issues', [])
        assert any(
            i['check_name'] == 'balance_delta_synthesised' for i in issues
        ), f"Expected balance_delta_synthesised in {issues}"

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_published_dataset_carries_collector_specific_metadata(self):
        """Regression: same as above but verifies all TenneT-specific
        _get_metadata fields propagate (country_code, market, resolution,
        data_fields, api_version, balance_delta_status) — not just the
        ones the original `_create_dataset` happened to duplicate."""
        collector = TennetCollector(api_key="test_api_key")
        settlement_df = create_sample_settlement_prices_df()
        balance_df = create_sample_balance_delta_df()

        collector.client.query_settlement_prices = Mock(return_value=settlement_df)
        collector.client.query_balance_delta = Mock(return_value=balance_df)

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
        end = start + timedelta(days=1)
        dataset = await collector.collect(start, end)

        for key in (
            'country_code', 'market', 'resolution',
            'data_fields', 'api_version', 'balance_delta_status',
        ):
            assert key in dataset.metadata, f"missing {key} in published metadata"
        # Backwards-compat alias
        assert dataset.metadata['country'] == 'NL'

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_422_also_swallowed(self):
        """Any permanent status (422/400/401/403/404) on balance_delta
        produces None, not an exception — covers the original #25 422
        case in case the endpoint resurrects with a different status."""
        collector = TennetCollector(api_key="test_api_key")
        settlement_df = create_sample_settlement_prices_df()

        for status in (400, 401, 403, 404, 422):
            collector.client.query_settlement_prices = Mock(return_value=settlement_df)
            collector.client.query_balance_delta = Mock(
                side_effect=self._http_error_with_status(status)
            )
            amsterdam_tz = ZoneInfo('Europe/Amsterdam')
            start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
            end = start + timedelta(days=1)

            result = await collector._fetch_raw_data(start, end)
            assert result['balance_delta'] is None, (
                f"HTTP {status} should be swallowed for balance_delta"
            )

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_transient_stops_and_publishes_partial(self):
        """Transient failures (5xx, 429) on balance_delta stop fetching
        further windows and do NOT raise: a retry of the whole fetch would
        re-spend the 8-calls-a-day key, and after a 429 lose the settlement
        prices too. (Was test_balance_delta_transient_still_raises; behaviour
        changed with Jeroen's approval 2026-12-12.)"""
        settlement_df = create_sample_settlement_prices_df()
        balance_df = create_sample_balance_delta_df()

        for status in (429, 500, 502, 503, 504):
            collector = TennetCollector(api_key="test_api_key")
            collector.client.query_settlement_prices = Mock(return_value=settlement_df)
            # First window succeeds, second fails: no third call may follow.
            collector.client.query_balance_delta = Mock(
                side_effect=[balance_df, self._http_error_with_status(status)]
            )
            amsterdam_tz = ZoneInfo('Europe/Amsterdam')
            start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
            end = start + timedelta(days=1)

            result = await collector._fetch_raw_data(start, end)

            assert collector.client.query_balance_delta.call_count == 2, status
            assert result['settlement_prices'] is settlement_df
            assert collector._last_balance_delta_status == 'partial', status
            (issue,) = [i for i in collector._collector_quality_issues
                        if i['check_name'] == 'balance_delta_partial']
            assert issue['details']['http_status'] == status
            assert (issue['details']['chunks_ok'], issue['details']['chunks_total']) == (1, 6)

    def _429(self, **headers):
        """A 429 whose own response carries these headers."""
        exc = Exception("429 Client Error: Too Many Requests for url: ...")
        exc.response = MagicMock(status_code=429, headers=headers)
        return exc

    async def _run(self, side_effect, last_seen=None):
        collector = TennetCollector(api_key="test_api_key")
        collector._quota_remaining = last_seen
        collector.client.query_settlement_prices = Mock(
            return_value=create_sample_settlement_prices_df())
        collector.client.query_balance_delta = Mock(side_effect=side_effect)
        start = datetime(2026, 6, 7, 0, 0, tzinfo=ZoneInfo('Europe/Amsterdam'))
        sleeps = []
        async def fake_sleep(s):
            sleeps.append(s)
        with patch('collectors.tennet.asyncio.sleep', fake_sleep):
            await collector._fetch_raw_data(start, start + timedelta(days=1))
        partial = [i for i in collector._collector_quality_issues
                   if i['check_name'] == 'balance_delta_partial']
        return collector, partial, sleeps

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_burst_429_retries_once_then_paces(self):
        """A 429 whose own headers say day quota is left (Remaining-Day 6) is
        a burst limit: the window is retried once, every later window waits
        the same pause first, and the day completes."""
        df = create_sample_balance_delta_df()
        collector, partial, sleeps = await self._run(
            [df, df, self._429(**{'X-RateLimit-Remaining-Day': '6'}), df, df, df, df])
        assert collector.client.query_balance_delta.call_count == 7
        assert partial == []
        assert sleeps == [30.0] * 4  # the retry, then windows 4-6

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_retry_after_sets_the_wait(self):
        """No Remaining-Day on the 429, a short Retry-After: burst, and the
        wait honours Retry-After; a long one is not worth a call."""
        df = create_sample_balance_delta_df()
        _, partial, sleeps = await self._run(
            [df, self._429(**{'Retry-After': '45'}), df, df, df, df, df])
        assert partial == [] and sleeps[0] == 45
        collector, partial, sleeps = await self._run(
            [df, self._429(**{'Retry-After': '3600'}), df])
        assert collector.client.query_balance_delta.call_count == 2 and sleeps == []
        assert partial[0]['details']['rate_limit_headers'] == {'Retry-After': '3600'}

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_429_without_day_quota_does_not_retry(self):
        """Day quota spent per the 429 itself, or no rate-limit headers on it:
        stop at once. A quota left over from an EARLIER response ('5') must
        not count, since a retry would only burn a call."""
        df = create_sample_balance_delta_df()
        for err, reason in (
            (self._429(**{'X-RateLimit-Remaining-Day': '0'}), 'rate limited (daily quota exhausted)'),
            (self._429(), 'rate limited (which limit unknown)'),
        ):
            collector, (issue,), sleeps = await self._run([df, err, df], last_seen='5')
            assert collector.client.query_balance_delta.call_count == 2
            assert sleeps == []
            assert issue['details']['reason'] == reason
            assert issue['details']['quota_last_seen'] == '5'
            assert issue['details']['burst_retries'] == 0

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_burst_read_from_real_requests_error(self):
        """tenneteu raises requests' own HTTPError (raise_for_status); its
        headers are case-insensitive and may arrive lowercase."""
        import requests
        resp = requests.Response()
        resp.status_code = 429
        resp.headers['x-ratelimit-remaining-day'] = '6'
        resp.headers['x-ratelimit-limit-second'] = '3'
        err = requests.exceptions.HTTPError('429 Client Error', response=resp)
        df = create_sample_balance_delta_df()
        collector, partial, _ = await self._run([df, err, df, df, df, df, df])
        assert collector.client.query_balance_delta.call_count == 7 and partial == []
        assert collector._rate_limit_headers(err) == {
            'X-RateLimit-Remaining-Day': '6', 'x-ratelimit-limit-second': '3'}

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_balance_delta_only_one_burst_retry_per_run(self):
        """A second burst 429, on the retry or a later window, stops: at most
        6 windows + 1 retry for balance delta on a 24-hour day."""
        df = create_sample_balance_delta_df()
        burst = lambda: self._429(**{'X-RateLimit-Remaining-Day': '6'})
        collector, (issue,), _ = await self._run([df, burst(), burst(), df])
        assert collector.client.query_balance_delta.call_count == 3
        assert issue['details']['reason'] == 'rate limited (burst limit; day quota not spent)'
        assert issue['details']['burst_retries'] == 1
        assert issue['details']['rate_limit_headers'] == {'X-RateLimit-Remaining-Day': '6'}
        collector, (issue,), _ = await self._run([df, burst(), df, burst(), df])
        assert collector.client.query_balance_delta.call_count == 4

    @pytest.mark.unit
    @pytest.mark.asyncio
    async def test_settlement_prices_permanent_still_bails_out(self):
        """Regression check: the existing classifier behaviour on the
        primary signal must not change. settlement_prices 422 still raises
        NonRetryableError immediately."""
        from collectors.base import NonRetryableError
        collector = TennetCollector(api_key="test_api_key")

        collector.client.query_settlement_prices = Mock(
            side_effect=self._http_error_with_status(422)
        )
        # balance_delta should never be reached — but mock it defensively
        collector.client.query_balance_delta = Mock(return_value=None)

        amsterdam_tz = ZoneInfo('Europe/Amsterdam')
        start = datetime(2026, 6, 7, 0, 0, tzinfo=amsterdam_tz)
        end = start + timedelta(days=1)

        with pytest.raises(NonRetryableError, match="HTTP 422"):
            await collector._fetch_raw_data(start, end)

        # Confirm balance_delta was NOT called — settlement_prices error
        # short-circuited the whole fetch.
        collector.client.query_balance_delta.assert_not_called()


if __name__ == "__main__":
    pytest.main([__file__, "-v"])
