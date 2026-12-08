"""Keyed vs free Open-Meteo endpoint selection (H10).

The key is optional: unset or empty must leave every collector on the free
endpoint with unchanged params, and a set key must move every collector to the
customer endpoint. The collectors are driven through their real fetch method
with a recording session, so a collector that bypasses `forecast_request`
fails here.
"""
import asyncio

import pytest

from collectors._openmeteo_shared import (
    API_KEY_ENV,
    CUSTOMER_FORECAST_URL,
    FREE_FORECAST_URL,
    forecast_request,
)
from collectors.openmeteo_offshore_wind import OpenMeteoOffshoreWindCollector
from collectors.openmeteo_solar import OpenMeteoSolarCollector
from collectors.openmeteo_weather import OpenMeteoWeatherCollector

LOC = {"name": "X", "lat": 52.0, "lon": 5.0}


class _Resp:
    status = 200

    async def json(self):
        return {"hourly": {"time": []}}

    async def text(self):
        return ""

    async def __aenter__(self):
        return self

    async def __aexit__(self, *a):
        return False


class _Session:
    def __init__(self):
        self.calls = []

    def get(self, url, params=None, **kw):
        self.calls.append((url, dict(params or {})))
        return _Resp()


def _collectors():
    return [
        OpenMeteoWeatherCollector(locations=[LOC]),
        OpenMeteoSolarCollector(locations=[LOC]),
        OpenMeteoOffshoreWindCollector(locations=[LOC]),
    ]


def _fetch(collector, session):
    return asyncio.run(collector._fetch_location_data(session, LOC))


@pytest.mark.parametrize("value", [None, "", "   "])
def test_no_key_uses_free_endpoint_unchanged(monkeypatch, value):
    if value is None:
        monkeypatch.delenv(API_KEY_ENV, raising=False)
    else:
        monkeypatch.setenv(API_KEY_ENV, value)
    params = {"latitude": 1}
    url, out = forecast_request(params)
    assert url == FREE_FORECAST_URL
    assert out == params and "apikey" not in out


def test_key_uses_customer_endpoint(monkeypatch):
    monkeypatch.setenv(API_KEY_ENV, "k123")
    params = {"latitude": 1}
    url, out = forecast_request(params)
    assert url == CUSTOMER_FORECAST_URL
    assert out == {"latitude": 1, "apikey": "k123"}
    assert params == {"latitude": 1}, "caller's params must not be mutated"


@pytest.mark.parametrize("key,url", [(None, FREE_FORECAST_URL),
                                     ("k123", CUSTOMER_FORECAST_URL)])
def test_every_collector_routes_through_forecast_request(monkeypatch, key, url):
    if key is None:
        monkeypatch.delenv(API_KEY_ENV, raising=False)
    else:
        monkeypatch.setenv(API_KEY_ENV, key)
    for collector in _collectors():
        session = _Session()
        _fetch(collector, session)
        assert session.calls, f"{type(collector).__name__} made no request"
        got_url, got_params = session.calls[0]
        assert got_url == url, type(collector).__name__
        assert (got_params.get("apikey") == key), type(collector).__name__
