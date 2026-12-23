"""Manual tests call live APIs with real keys and quotas: skip them unless asked for."""
import os

import pytest


@pytest.fixture(autouse=True)
def _live_calls_need_opt_in():
    if os.environ.get('EDH_LIVE_TESTS') != '1':
        pytest.skip('calls live APIs; set EDH_LIVE_TESTS=1 to run')
