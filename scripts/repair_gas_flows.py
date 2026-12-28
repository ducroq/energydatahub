"""Rewrite the archived gas_flows files with Dutch totals (2026-12-28, #110).

Until then the collector sent ENTSOG an `operatorCountry` filter it ignores, so every file
summed all of Europe, counted virtual points twice, and gave the running gas day a partial
or zero total. Each file gets the two last gas days before its run day (metadata end_time)
that had also finished (06:00 next day) when it was collected; a night retry ran before
that. Values are ENTSOG's current ones, so later revisions are included. A day with fewer
than MIN_POINTS points is not used; a file that needs it is left and named. `usage_notes`
is replaced too, with a line saying the file was repaired.
The current copies (data/gas_flows.json, docs/) are left to the next run.

Usage: venv/bin/python scripts/repair_gas_flows.py [--dry-run]; then git add -f data/*_gas_flows.json
"""
import argparse
import asyncio
import base64
import glob
import logging
import os
import sys
from datetime import datetime, timedelta, timezone
from zoneinfo import ZoneInfo

ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
sys.path.insert(0, ROOT)

from collectors.entsog_flows import EntsogFlowsCollector  # noqa: E402
from scripts.repair_genmix_nl import write_verified  # noqa: E402
from utils.helpers import load_data_file, load_secrets  # noqa: E402
from utils.secure_data_handler import SecureDataHandler  # noqa: E402

TZ = ZoneInfo('Europe/Amsterdam')
MIN_POINTS = 60   # each of the 345 days fetched on 2026-12-28 had 64 or 65
NOTE = 'Rewritten 2026-12-28: totals were of all Europe (#110); values as ENTSOG served them that day'


def finished_days(name, end_time):
    """The two last gas days a run could have had, oldest first."""
    run_day = datetime.fromisoformat(end_time).astimezone(TZ).replace(hour=0, minute=0, second=0, microsecond=0)
    stamp = datetime.strptime(name[:13], '%y%m%d_%H%M%S').replace(tzinfo=timezone.utc)
    if name[7:13] == '235959':   # a backfill: the stamp only sorts it
        stamp = run_day + timedelta(days=2)
    days = [run_day - timedelta(days=n) for n in range(1, 5)]
    done = [d for d in days if (d + timedelta(days=1)).replace(hour=6) <= stamp]
    return [d.isoformat() for d in reversed(done[:2])]


async def fetch_all(first, last):
    """{day iso: totals} in 30-day chunks: ENTSOG times out on longer ones."""
    days, start = {}, first
    while start <= last:
        end = min(start + timedelta(days=30), last + timedelta(days=1))
        collector = EntsogFlowsCollector(country_code='NL')
        for attempt in range(6):
            try:
                raw = await collector._fetch_raw_data(start, end)
                break
            except Exception as e:
                logging.warning(f'{start:%Y-%m-%d}: attempt {attempt + 1}: {type(e).__name__}')
                await asyncio.sleep(3)
        else:
            raise SystemExit(f'ENTSOG gave nothing for {start:%Y-%m-%d}; nothing written')
        days.update({d: v for d, v in collector._parse_response(raw, start, end).items()
                     if v['entry_points'] + v['exit_points'] >= MIN_POINTS})
        start = end
    return days


def main():
    parser = argparse.ArgumentParser(description=__doc__.split('\n')[0])
    parser.add_argument('--dry-run', action='store_true')
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING)
    cfg = load_secrets(ROOT)
    handler = SecureDataHandler(*(base64.b64decode(cfg.get('security_keys', k))
                                  for k in ('encryption', 'hmac')))
    files = sorted(glob.glob(os.path.join(ROOT, 'data', '[0-9]*_[0-9]*_gas_flows.json')))
    dates = {f: datetime.strptime(os.path.basename(f)[:6], '%y%m%d').replace(tzinfo=TZ) for f in files}
    days = asyncio.run(fetch_all(min(dates.values()) - timedelta(days=5), max(dates.values())))
    notes = EntsogFlowsCollector()._get_metadata(datetime.now(TZ), datetime.now(TZ))['usage_notes']
    done, skipped = 0, []
    for path in files:
        raw = load_data_file(path, handler)
        want = finished_days(os.path.basename(path), raw['metadata']['end_time'])
        if not all(d in days for d in want):
            skipped.append(os.path.basename(path))
            continue
        raw['metadata']['usage_notes'] = notes + [NOTE]
        raw['data'] = {d: days[d] for d in want}
        if not args.dry_run:
            write_verified(raw, path, handler, True)
        done += 1
    totals = [v['entry_total_gwh'] for v in days.values()]
    print(f"{'would rewrite' if args.dry_run else 'rewrote'} {done} of {len(files)} files, "
          f"{len(days)} days, entry {min(totals)} to {max(totals)} GWh; left: {skipped}")


if __name__ == '__main__':
    main()
