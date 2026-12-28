"""A missing NED series warns and never blocks the other feeds (Jeroen, 2026-12-28)."""
from copy import deepcopy
from itertools import combinations, product

import pytest

from scripts.detect_schema_drift import _partition_member_drift
from utils.shape_signature import compute_shape_signature

FEED = 'ned_production.json'
SLOTS = list(product(('solar', 'wind_onshore', 'wind_offshore'), ('forecast', 'actual')))
ROW = {'capacity_kw': 1.0, 'volume_kwh': 1.0, 'utilization_pct': 0.1, 'co2_kg': 0.0}


def payload(present=SLOTS):
    data = {kind: {} for kind, _ in SLOTS}   # a lost type stays, empty, as the collector does
    for kind, name in present:
        data[kind][name] = {'2026-12-28T00:00:00+01:00': dict(ROW)}
    return {'metadata': {'source': 'NED'}, 'data': data}


def excused(before, after, feed=FEED):
    def sidecar(p):
        return {'feeds': {feed: {'shape_signature': compute_shape_signature(p)}}}
    changed = [{'feed': feed, 'previous_hash': 'a', 'current_hash': 'b'}]
    drift, enforced = _partition_member_drift(changed, sidecar(before), sidecar(after))
    assert len(drift) + len(enforced) == 1
    return drift[0]['member_drift'] if drift else None


def test_no_set_of_series_can_block_the_other_feeds():
    sets = [c for n in range(1, 7) for c in combinations(SLOTS, n)]
    assert len(sets) == 63
    for before, after in product(sets, sets):
        if before != after:
            assert excused(payload(before), payload(after))


def test_the_missing_series_is_named():
    drift = excused(payload(), payload(SLOTS[1:]))
    assert drift['removed'] == ['solar/forecast'] and len(drift['retained']) == 5


def test_a_loss_that_reports_itself_is_excused_too():
    """What production publishes: a lost series also adds the collector's own issue list."""
    short = payload(SLOTS[1:])
    short['metadata']['collector_quality_issues'] = [{'check_name': 'partial_fetch_failed'}]
    assert excused(payload(), short) and excused(short, payload())


def _rename_series(p):
    for kind in p['data'].values():
        kind['prognosis'] = kind.pop('forecast')


def _drop_type(p):
    del p['data']['solar']


def _lose_field(p):
    del p['data']['solar']['actual']['2026-12-28T00:00:00+01:00']['volume_kwh']


def _lose_series_and_field(p):
    del p['data']['wind_onshore']['forecast']
    _lose_field(p)


def _change_metadata(p):
    p['metadata'] = {'origin': 'NED'}
    del p['data']['solar']['forecast']


def _lose_all(p):
    p['data'] = {kind: {} for kind in p['data']}


@pytest.mark.parametrize('damage', [
    _rename_series, _drop_type, _lose_field, _lose_series_and_field, _change_metadata, _lose_all])
def test_other_changes_still_fail(damage):
    after = deepcopy(payload())
    damage(after)
    assert excused(payload(), after) is None


def test_only_the_registered_feed_is_excused():
    assert excused(payload(), payload(SLOTS[1:]), feed='grid_imbalance.json') is None
