"""A feed keyed by like members must be registered with the drift tripwire (#44).

Unregistered, a missing location or series can block the publish of every feed.
Limits: membership is read from the committed sidecar, so a new feed is judged from the
first code push after its first published run. Not seen: a feed whose members differ in
shape or that delivered only one, and members one level down (`wind_forecast`).
"""

import json
from pathlib import Path

from scripts.detect_schema_drift import (
    CRITICAL_FEEDS, MEMBER_MAPPED_FEEDS, NESTED_SERIES_FEEDS, VOLATILE_SHAPE_FEEDS)

SIDECAR = Path(__file__).resolve().parents[2] / 'data' / '_shape_signatures.json'

# Like members, left unregistered on purpose.
EXEMPT = {
    'nordic_hydro.json': "H6's call: the comment above MEMBER_MAPPED_FEEDS",
    'market_history.json': 'keyed by field (gas_ttf, carbon_eua): losing one is a real break',
}


def like_member_feeds(feeds):
    """Feeds whose `data` holds two or more keys that all have the same dict shape."""
    found = set()
    for name, entry in feeds.items():
        data = entry['shape_signature'].get('keys', {}).get('data')
        members = data.get('keys', {}) if isinstance(data, dict) else {}
        shapes = list(members.values())
        if len(shapes) > 1 and isinstance(shapes[0], dict) and all(s == shapes[0] for s in shapes):
            found.add(name)
    return found


def unregistered(feeds):
    known = (MEMBER_MAPPED_FEEDS | set(NESTED_SERIES_FEEDS) | CRITICAL_FEEDS
             | VOLATILE_SHAPE_FEEDS | set(EXEMPT))
    return like_member_feeds(feeds) - known


def test_every_feed_of_like_members_is_registered():
    feeds = json.loads(SIDECAR.read_text())['feeds']
    assert feeds
    assert not unregistered(feeds), (
        'Add to MEMBER_MAPPED_FEEDS or NESTED_SERIES_FEEDS (scripts/detect_schema_drift.py), '
        f'or to EXEMPT here with the reason: {sorted(unregistered(feeds))}')


def test_a_new_unregistered_feed_is_named():
    member = {'_kind': 'timestamp_map', 'value_shape': 'float'}
    data = {'_kind': 'dict', 'keys': {'A_NL': member, 'B_NL': member}}
    feed = {'shape_signature': {'_kind': 'dict', 'keys': {'data': data, 'metadata': {}}}}
    assert unregistered({'new_feed.json': feed}) == {'new_feed.json'}
