"""Slot guard and safety stops of scripts/run_collection.sh, on throwaway repos."""
import json
import os
import subprocess
from datetime import datetime, timedelta
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / 'scripts' / 'run_collection.sh'
SLOT = (datetime.now(ZoneInfo('Europe/Amsterdam')) - timedelta(hours=14, minutes=30)).date()


def git(*args, cwd):
    subprocess.run(['git', '-c', 'user.name=t', '-c', 'user.email=t@t', *args],
                   cwd=cwd, check=True, capture_output=True)


@pytest.fixture
def run(tmp_path):
    origin, work = tmp_path / 'origin', tmp_path / 'clone'

    def _run(slot_date, points, marker=True, attempts=None):
        (origin / 'data').mkdir(parents=True)
        (origin / 'scripts').mkdir()
        git('init', '-q', '-b', 'main', cwd=origin)
        (origin / 'data' / 'data_quality_report.json').write_text(json.dumps({
            'slot_date': slot_date,
            'dataset_reports': [{'dataset_name': 'entsoe', 'data_points': points}]}))
        # Stands in for the re-exec target: reaching it means the guard said "collect".
        (origin / 'scripts' / 'run_collection.sh').write_text('echo COLLECTING\n')
        git('add', '-A', cwd=origin)
        git('commit', '-qm', 'x', cwd=origin)
        git('clone', '-q', str(origin), str(work), cwd=tmp_path)
        (work / 'data' / 'leftover.json').write_text('{}')
        if marker:
            (work / '.git' / 'edh-collector').touch()
        state = tmp_path / 'state'
        state.mkdir()
        if attempts is not None:
            (state / 'attempts').write_text(f'{SLOT} {attempts}\n')
        env = {**os.environ, 'EDH_DIR': str(work), 'EDH_STATE_DIR': str(state),
               'EDH_ENV_FILE': str(tmp_path / 'env')}
        env.pop('EDH_REEXEC', None)
        p = subprocess.run(['bash', str(SCRIPT)], env=env, capture_output=True, text=True)
        return p, work

    return _run


def test_complete_slot_is_skipped(run):
    p, _ = run(str(SLOT), 192)
    assert p.returncode == 0 and 'already published' in p.stdout and 'COLLECTING' not in p.stdout


@pytest.mark.parametrize('slot_date,points', [
    (str(SLOT - timedelta(days=1)), 192), (str(SLOT), 96), ('none', 192), (None, 192)])
def test_missing_short_or_undated_slot_is_collected(run, slot_date, points):
    p, work = run(slot_date, points)
    assert p.returncode == 0 and 'COLLECTING' in p.stdout, p.stderr
    assert not (work / 'data' / 'leftover.json').exists()


def test_newer_slot_is_never_overwritten(run):
    p, _ = run(str(SLOT + timedelta(days=1)), 96)
    assert 'COLLECTING' not in p.stdout


def test_attempts_are_capped(run):
    p, _ = run(str(SLOT - timedelta(days=1)), 192, attempts=6)
    assert p.returncode == 0 and 'attempts used' in p.stdout and 'COLLECTING' not in p.stdout


def test_refuses_a_clone_that_is_not_its_own(run):
    p, work = run(str(SLOT - timedelta(days=1)), 192, marker=False)
    assert p.returncode == 1 and (work / 'data' / 'leftover.json').exists()
