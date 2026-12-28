"""Read back the timestamped files of one earlier run, keyed as the quality checks name them."""
import json
from pathlib import Path

from utils.data_types import EnhancedDataSet


def latest_run_before(data_dir, day):
    """Prefix yymmdd_HHMMSS of the newest run from before `day`, '' if there is none."""
    runs = {p.name[:13] for p in Path(data_dir).glob('[0-9]*_load_forecast.json')}
    return max((r for r in runs if r[:6] < day.strftime('%y%m%d')), default='')


def load_run(data_dir, prefix, handler):
    """{dataset name as in quality_datasets: EnhancedDataSet} for one run's files.
    A file stamped a second later than `prefix` is not found; that feed is then absent."""
    if not prefix:
        return {}
    out = {}
    for path in sorted(Path(data_dir).glob(f'{prefix}_*.json')):
        name = path.stem[14:]
        text = path.read_text()
        doc = json.loads(text) if text.lstrip().startswith('{') else handler.decrypt_and_verify(text)
        doc = json.loads(doc) if isinstance(doc, str) else doc
        if name in ('energy_price_forecast', 'wind_forecast'):
            for key, part in (doc.get('data') or doc).items():
                if isinstance(part, dict) and 'data' in part:
                    key = 'wind_forecast' if key == 'entsoe_wind_generation' else key
                    out[key] = EnhancedDataSet(metadata=part['metadata'], data=part['data'])
        else:
            out[name] = EnhancedDataSet(metadata=doc.get('metadata', {}), data=doc.get('data', doc))
    return out
