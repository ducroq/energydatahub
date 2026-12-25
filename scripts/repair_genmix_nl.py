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
serves for that instant (within TOL_MW) and Aggregated differs, or when its whole
series in the file reads as Consumption (pass 2, 2026-12-13; rule in repair_cells).
Any other value, such as an ordinary later revision, stays as published; so do
absent fields and timestamps. Nothing else in the file changes, and no point or
field is added. Each file is rewritten in place (same name, so Augur's
filename-ordered merge is unaffected) through a temporary file that is decrypted
back and checked before os.replace.

Second rule (2026-12-25, #107): a row where every published type is exactly 0 is an
ENTSO-E placeholder, never generation. Each such row is replaced by today's
Aggregated values, but only when ENTSO-E now has all of them and they are not all 0
(repaired: 12-18 14:15 to 12-19 13:30, and 12-08 07:15; 10-25 02:00+02:00 had no
replacement). See repair_zero_rows.

The current copies (data/generation_mix.json, docs/) are left to the next run.

Usage:
    venv/bin/python scripts/repair_genmix_nl.py --dry-run
    venv/bin/python scripts/repair_genmix_nl.py --zero-rows  # second rule only, few fetches
    venv/bin/python scripts/repair_genmix_nl.py            # then git add -f data/*_generation_mix.json
"""

import argparse
import base64
import glob
import json
import logging
import os
import statistics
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
SERIES_RATIO = 0.1     # median |v-Cons|/|Agg-Cons| under this: the series is Consumption
SERIES_MIN_CELLS = 12  # fewer judgeable cells: no series verdict, exact matches only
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
    """{(ts, field): new_value} for every published cell that carries Consumption.

    A cell is replaced when it equals Consumption (pass 1), or when its whole
    series in this file (one field) reads as Consumption: the original bug took
    the wrong column for an entire query, and ENTSO-E has since revised
    Consumption, so exact matches miss it (09-05 gas: published 68.4,
    Consumption now 65.9, Aggregated 1498.9). A series reads as Consumption
    when, over all its cells where the two series are more than SEPARATION_MW
    apart, the median of |value - Cons| / |Agg - Cons| is under SERIES_RATIO.
    Cells already equal to Aggregated vote too (ratio 1), so a correct series
    with a few early readings revised since is not judged on those alone. Run it
    on the ORIGINAL files: pass 1's replacements would vote as Aggregated. Per cell, judging only by
    nearness would also replace early Aggregated readings that ENTSO-E later
    revised (03-27 onshore wind: 79 of 96 cells nearer Consumption, none near it).

    Matching is by instant (UTC), so the doubled hour on the October DST day
    keeps its two offsets apart.
    """
    if df is None or df.empty:
        return {}
    index_utc = df.index.tz_convert('UTC')
    by_instant = {t: i for i, t in enumerate(index_utc)}
    cells = []          # (ts, field, value, agg, cons)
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
            cells.append((ts, field, value, float(agg), float(cons)))

    ratios = {}
    for _, field, value, agg, cons in cells:
        if abs(agg - cons) > SEPARATION_MW:
            ratios.setdefault(field, []).append(abs(value - cons) / abs(agg - cons))
    consumption_series = {
        f for f, r in ratios.items()
        if len(r) >= SERIES_MIN_CELLS and statistics.median(r) < SERIES_RATIO
    }

    fixes = {}
    for ts, field, value, agg, cons in cells:
        exact = abs(value - cons) <= TOL_MW and abs(value - agg) > TOL_MW
        in_series = (field in consumption_series and abs(agg - cons) > SEPARATION_MW
                     and abs(value - cons) < abs(value - agg))
        if exact or in_series:
            fixes[(ts, field)] = agg
    return fixes


def is_zero_row(fields: dict) -> bool:
    return len(fields) >= 2 and all(v == 0 for v in fields.values())


def repair_zero_rows(published: dict, df: pd.DataFrame) -> dict:
    """{(ts, field): new_value} for rows published with every type at 0 (#107).

    A row is replaced whole or not at all: if ENTSO-E still lacks one of its
    types, or still says 0 for all of them, the row stays as published.
    """
    if df is None or df.empty:
        return {}
    by_instant = {t: i for i, t in enumerate(df.index.tz_convert('UTC'))}
    fixes = {}
    for ts, fields in published.items():
        if not is_zero_row(fields):
            continue
        row = by_instant.get(pd.Timestamp(ts).tz_convert('UTC'))
        if row is None:
            continue
        new = {}
        for field in fields:
            fragment = entsoe_name(field)
            col = column_pair(df, fragment)[0] if fragment else None
            if col is None or pd.isna(df[col].iloc[row]):
                break
            new[field] = float(df[col].iloc[row])
        if len(new) == len(fields) and any(new.values()):
            fixes.update({(ts, field): value for field, value in new.items()})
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
    parser.add_argument('--zero-rows', action='store_true',
                        help='only the all-types-zero rule; fetches only files that hold such a row')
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
        if args.zero_rows and not any(is_zero_row(fields) for fields in published.values()):
            totals['files_clean'] += 1
            continue
        try:
            df = fetch(client, published)
        except Exception as e:  # one bad day must not stop the run
            totals['fetch_failed'] += 1
            log.warning(f"{name}: fetch failed ({type(e).__name__}) — left as is")
            continue
        fixes = repair_zero_rows(published, df)
        if not args.zero_rows:
            # Zero rows are repaired whole or not at all, so the cell rule never sees them.
            others = {ts: f for ts, f in published.items() if not is_zero_row(f)}
            fixes = {**repair_cells(others, df), **fixes}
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
