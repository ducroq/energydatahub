#!/usr/bin/env python3
"""Damage real published data, one series at a time, and count what the quality checks notice.

Usage (needs secrets.ini; writes nothing):
    venv/bin/python scripts/measure_check_coverage.py                    # newest run
    venv/bin/python scripts/measure_check_coverage.py --replay 90        # what fires undamaged

Measures `utils/data_quality.py` only: not the span check, the drift gate, the collectors' own
warnings or the ENTSO-E hold in run_collection.sh. A miss is not always a fault: a dry week or
a dark night is legitimately zero. Per dataset at most 24 series are damaged. Compare a run
with an earlier one before and after changing a check.
"""
import argparse
import base64
import collections
import copy
import logging
import sys
from concurrent.futures import ProcessPoolExecutor
from datetime import datetime, timedelta
from pathlib import Path

ROOT = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(ROOT))

import utils.data_quality as dq  # noqa: E402
from utils import previous_run  # noqa: E402
from utils.data_types import EnhancedDataSet  # noqa: E402
from utils.helpers import load_secrets  # noqa: E402
from utils.secure_data_handler import SecureDataHandler  # noqa: E402

KINDS = ('zeros', 'frozen', 'x4', 'x1000', 'spike', 'hole', 'replay')
MAX_SERIES = 24


def load_run(prefix):
    cfg = load_secrets(str(ROOT))
    handler = SecureDataHandler(base64.b64decode(cfg.get('security_keys', 'encryption')),
                                base64.b64decode(cfg.get('security_keys', 'hmac')))
    return previous_run.load_run(ROOT / 'data', prefix, handler)


def load_before(prefix):
    day = datetime.strptime(prefix[:6], '%y%m%d')
    return load_run(previous_run.latest_run_before(ROOT / 'data', day))


def series_of(node, path=()):
    """Yield (path to a timestamp map, field or None) for every numeric series."""
    if not isinstance(node, dict) or not node:
        return
    if all(dq._is_timestamp_str(k) for k in list(node)[:5]):
        fields = {f for r in node.values() if isinstance(r, dict)
                  for f, v in r.items() if _num(v)}
        if any(_num(r) for r in node.values()):
            yield path, None
        for field in sorted(fields):
            yield path, field
    else:
        for key in node:
            yield from series_of(node[key], path + (key,))


def _num(v):
    return isinstance(v, (int, float)) and not isinstance(v, bool)


def damage(kind, data, path, field, before=None):
    """Damage one series in place; False when this damage means nothing for it.
    'replay' = the previous run's values under this run's dates."""
    node = data
    for key in path:
        node = node[key]
    get = (lambda t: node[t]) if field is None else (lambda t: (node[t] or {}).get(field))

    def put(t, v):
        if field is None:
            node[t] = v
        else:
            node[t][field] = v

    stamps = [t for t in node if _num(get(t))]
    values = [get(t) for t in stamps]
    if len(stamps) < 4 or not any(values):
        return False
    if kind == 'zeros':
        for t in stamps:
            put(t, 0.0)
    elif kind == 'frozen':
        if len(set(values)) < 3:
            return False
        for t in stamps:
            put(t, next(v for v in values if v))
    elif kind in ('x4', 'x1000'):
        for t in stamps:
            put(t, get(t) * (4 if kind == 'x4' else 1000))
    elif kind == 'spike':
        i = max(range(len(values)), key=lambda i: abs(values[i]))
        put(stamps[i], values[i] * 20)
    elif kind == 'replay':
        old = dq._values_by_time(before).get('/'.join([*path, *([field] if field else [])]) or 'value', {})
        moved = [(t, old[at]) for t in stamps
                 if (at := (datetime.fromisoformat(t) - timedelta(days=1)).timestamp()) in old]
        if len(moved) < 12 or len({v for _, v in moved}) < 3:
            return False
        for t, v in moved:
            put(t, v)
    elif kind == 'hole':
        if len(stamps) < 12:
            return False
        quarter = len(stamps) // 4
        for t in stamps[quarter:2 * quarter]:
            if field is None or len(node[t]) == 1:
                del node[t]
            else:
                del node[t][field]
    return True


def issues(datasets, previous):
    report = dq.validate_pipeline(datasets, previous=previous)
    return {(d.dataset_name, i.check_name, i.message) for d in report.dataset_reports
            for i in d.issues if i.severity is not dq.Severity.INFO}


def coverage(run, previous):
    pair = set(dq.PRICE_AGREEMENT_PAIR)
    total = collections.Counter()
    print(f"{'dataset':33s}{'series':>7s}" + ''.join(f'{k:>9s}' for k in KINDS))
    for name in run:
        related = {n: run[n] for n in run if n == name or (name in pair and n in pair)}
        before = issues(related, previous)
        found = list(series_of(run[name].data))
        cells = []
        for kind in KINDS:
            hit = tried = 0
            for path, field in found[::-(-len(found) // MAX_SERIES) or 1]:
                data = copy.deepcopy(run[name].data)
                old = previous[name].data if name in previous else None
                if not damage(kind, data, path, field, old):
                    continue
                tried += 1
                broken = EnhancedDataSet(metadata=run[name].metadata, data=data)
                hit += bool(issues({**related, name: broken}, previous) - before)
            total[kind, 'hit'] += hit
            total[kind, 'tried'] += tried
            cells.append(f'{hit}/{tried}' if tried else '-')
        print(f'{name:33s}{len(found):7d}' + ''.join(f'{c:>9s}' for c in cells))
    print(f"{'total':40s}" + ''.join(
        f"{total[k, 'hit']}/{total[k, 'tried']}".rjust(9) for k in KINDS))


def _fires(prefix):
    logging.disable(logging.CRITICAL)
    return prefix, sorted(i for i in issues(load_run(prefix), load_before(prefix)) if i[1] != 'staleness')


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--run', help='file prefix yymmdd_HHMMSS (default: newest)')
    parser.add_argument('--replay', type=int, metavar='N',
                        help='instead: list what fires on the last N undamaged runs')
    args = parser.parse_args()
    logging.disable(logging.CRITICAL)
    runs = sorted({p.name[:13] for p in (ROOT / 'data').glob('2[0-9]*_load_forecast.json')})
    if args.replay:
        with ProcessPoolExecutor(6) as pool:
            for prefix, fired in pool.map(_fires, runs[-args.replay:]):
                for name, check, message in fired:
                    print(prefix, name, check, message[:200])
        print(f'{len(runs[-args.replay:])} runs replayed (staleness left out: it depends on now)')
    else:
        prefix = args.run or runs[-1]
        coverage(load_run(prefix), load_before(prefix))


if __name__ == '__main__':
    main()
