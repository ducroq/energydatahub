"""
Repair archived NL generation_mix values that are ENTSO-E's Consumption series (2026-12-12).

Until the fix in collectors/entsoe_generation.py (`_actual_generation_column`),
the collector took the first A75 column whose name matched a type. For NL,
ENTSO-E serves ('X', 'Actual Aggregated') next to ('X', 'Actual Consumption'),
listed in an order that changed between queries (measured 2026-12-12:
Consumption first for 12-09 and 10-11, Aggregated first for 12-11), so on those
days the collector published Consumption as generation. 12-10 as published was
gas 56 MW, coal 0, nuclear 0, offshore 16 against 3389, 3142, 484, 3836
Aggregated. DE_LU and BE carry no Consumption series and were right.

The rule is per cell, not per file: a published NL value (timestamp, field) is
replaced by the Aggregated value only when it EQUALS the Consumption value ENTSO-E
serves for that instant (within TOL_MW) and Aggregated differs, or when it lies
nearer Consumption than Aggregated and the two are more than SEPARATION_MW apart
(pass 2, 2026-12-13: ENTSO-E revises Consumption too, so a published Consumption
value can match neither). A value nearer Aggregated, such as an ordinary later
revision, stays as published; so do
absent fields and timestamps. Nothing else in the file changes, and no point or
field is added. Each file is rewritten in place (same name, so Augur's
filename-ordered merge is unaffected) through a temporary file that is decrypted
back and checked before os.replace.

The current copies (data/generation_mix.json, docs/) are left to the next run.

Usage:
    venv/bin/python scripts/repair_genmix_nl.py --dry-run
    venv/bin/python scripts/repair_genmix_nl.py            # then git add -f data/*_generation_mix.json
"""

import argparse
import base64
import glob
import json
import logging
import os
import sys
from datetime import datetime, timezone

sys.path.insert(0, os.path.dirname(os.path.dirname(os.path.abspath(__file__))))

import pandas as pd  # noqa: E402

from collectors.entsoe_generation import EntsoeGenerationCollector  # noqa: E402
from utils.helpers import load_secrets, load_settings, save_data_file  # noqa: E402
from utils.secure_data_handler import SecureDataHandler  # noqa: E402

PROJECT_DIR = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
TOL_MW = 0.01
SEPARATION_MW = 10.0   # below this, the two series are too close to tell apart
AGG, CONS = 'Actual Aggregated', 'Actual Consumption'


def entsoe_name(field: str):
    """'fossil_gas_actual' -> the A75 column-name fragment the collector matches."""
    if not field.endswith('_actual'):
        return None
    return EntsoeGenerationCollector.TYPE_NAMES.get(field[:-len('_actual')])


def column_pair(df: pd.DataFrame, fragment: str):
    """(Aggregated, Consumption) columns for a type, either None."""
    found = {AGG: None, CONS: None}
    for col in df.columns:
        if isinstance(col, tuple) and fragment.lower() in str(col[0]).lower() and col[-1] in found:
            found[col[-1]] = found[col[-1]] or col
    return found[AGG], found[CONS]


def repair_cells(published: dict, df: pd.DataFrame) -> dict:
    """{(ts, field): new_value} for every published cell equal to Consumption.

    Matching is by instant (UTC), so the doubled hour on the October DST day
    keeps its two offsets apart.
    """
    if df is None or df.empty:
        return {}
    index_utc = df.index.tz_convert('UTC')
    by_instant = {t: i for i, t in enumerate(index_utc)}
    fixes = {}
    for ts, fields in published.items():
        row = by_instant.get(pd.Timestamp(ts).tz_convert('UTC'))
        if row is None:
            continue
        for field, value in fields.items():
            fragment = entsoe_name(field)
            if fragment is None:
                continue
            agg_col, cons_col = column_pair(df, fragment)
            if agg_col is None or cons_col is None:
                continue
            agg, cons = df[agg_col].iloc[row], df[cons_col].iloc[row]
            if pd.isna(agg) or pd.isna(cons):
                continue
            exact = abs(value - cons) <= TOL_MW and abs(value - agg) > TOL_MW
            # ENTSO-E revises Consumption too: 09-04 gas published 68.4 against
            # today's Consumption 65.9 and Aggregated 1498.9. A value nearer
            # Consumption, where the two series are far apart, is taken as
            # Consumption. Worst case (an old Aggregated value past the midpoint):
            # it becomes today's Aggregated, a newer vintage of the right series.
            nearer = abs(agg - cons) > SEPARATION_MW and abs(value - cons) < abs(value - agg)
            if exact or nearer:
                fixes[(ts, field)] = float(agg)
    return fixes


def fetch(client, published: dict) -> pd.DataFrame:
    """Both A75 series for NL, over the published span padded to whole hours in UTC
    (the API rounds period bounds to the hour)."""
    stamps = [pd.Timestamp(t).tz_convert('UTC') for t in published]
    start = min(stamps).floor('h') - pd.Timedelta(hours=1)
    end = max(stamps).ceil('h') + pd.Timedelta(hours=1)
    return client.query_generation('NL', start=start, end=end, psr_type=None)


def write_verified(raw: dict, path: str, handler, encrypt: bool) -> None:
    """Write next to the original, read it back, then replace atomically."""
    tmp = path + '.repair-tmp'
    try:
        save_data_file(data=raw, file_path=tmp, handler=handler, encrypt=encrypt)
        with open(tmp) as f:
            back = handler.decrypt_and_verify(f.read()) if encrypt else json.load(f)
        if back != json.loads(json.dumps(raw)):
            raise RuntimeError(f"{path}: read-back differs from what was written")
        os.replace(tmp, path)
    finally:
        if os.path.exists(tmp):
            os.remove(tmp)


def main() -> int:
    from entsoe import EntsoePandasClient

    parser = argparse.ArgumentParser(description=__doc__.split('\n\n')[0])
    parser.add_argument('--dry-run', action='store_true', help='compare and report, write nothing')
    parser.add_argument('--since', default='000000', help='only files dated on or after YYMMDD')
    args = parser.parse_args()
    logging.basicConfig(level=logging.WARNING, format='%(levelname)s %(message)s')
    log = logging.getLogger('repair')
    log.setLevel(logging.INFO)

    settings = load_settings(PROJECT_DIR, 'settings.ini')
    encrypt = bool(settings.getint('data', 'encryption'))
    secrets = load_secrets(PROJECT_DIR, 'secrets.ini')
    handler = SecureDataHandler(
        base64.b64decode(secrets.get('security_keys', 'encryption')),
        base64.b64decode(secrets.get('security_keys', 'hmac')),
    )
    client = EntsoePandasClient(api_key=secrets.get('api_keys', 'entsoe'))

    files = sorted(f for f in glob.glob(os.path.join(PROJECT_DIR, 'data', '[0-9]*_[0-9]*_generation_mix.json'))
                   if os.path.basename(f)[:6] >= args.since)
    totals = {'files_repaired': 0, 'cells_repaired': 0, 'files_clean': 0, 'no_nl': 0, 'fetch_failed': 0}
    for path in files:
        name = os.path.basename(path)
        with open(path) as f:
            content = f.read()
        raw = handler.decrypt_and_verify(content) if encrypt else json.loads(content)
        published = (raw.get('data') or {}).get('NL')
        if not published:
            totals['no_nl'] += 1
            continue
        try:
            df = fetch(client, published)
        except Exception as e:  # one bad day must not stop the run
            totals['fetch_failed'] += 1
            log.warning(f"{name}: fetch failed ({type(e).__name__}) — left as is")
            continue
        fixes = repair_cells(published, df)
        if not fixes:
            totals['files_clean'] += 1
            continue
        per_field = {}
        for (_, field) in fixes:
            per_field[field] = per_field.get(field, 0) + 1
        log.info(f"{name}: {len(fixes)} cells, {per_field}")
        totals['files_repaired'] += 1
        totals['cells_repaired'] += len(fixes)
        if not args.dry_run:
            for (ts, field), value in fixes.items():
                raw['data']['NL'][ts][field] = value
            write_verified(raw, path, handler, encrypt)
    log.info(f"{'would repair' if args.dry_run else 'repaired'}: {totals} "
             f"(at {datetime.now(timezone.utc).isoformat(timespec='seconds')})")
    return 1 if totals['fetch_failed'] else 0


if __name__ == '__main__':
    sys.exit(main())
