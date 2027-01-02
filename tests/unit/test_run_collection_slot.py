"""scripts/run_collection.sh end to end, on a throwaway bare origin with stub collectors."""
import hashlib
import json
import os
import shutil
import subprocess
import sys
import time
from datetime import datetime
from pathlib import Path
from zoneinfo import ZoneInfo

import pytest

SCRIPTS = Path(__file__).resolve().parents[2] / 'scripts'
SLOT = '2026-12-11'

# Behaviour comes from $STUB, which the test sets.
FETCHER = '''
import json, os, sys, pathlib
mode = os.environ["STUB"]; pts = int(os.environ.get("STUB_POINTS", "192"))
assert os.environ["TZ"] == "UTC" and os.environ["ENTSOE_API_KEY"] == "sekrit"
d = pathlib.Path("data")
(d / "gas_flows.json").write_text("fresh " + os.urandom(4).hex())
with (d / "_shape_observations.jsonl").open("a") as fh: fh.write("obs\\n")
if mode == "crash": sys.exit(1)
if mode == "noreport": sys.exit(0)
slot = "2020-01-01" if mode == "wrongday" else os.environ["COLLECTION_DATE"]
(d / "data_quality_report.json").write_text(json.dumps({"slot_date": slot,
    "overall_status": "critical" if mode == "critical" else "info",
    "dataset_reports": [{"dataset_name": "entsoe", "data_points": pts, "status": "info"}],
    "n": os.urandom(4).hex()}))
hook = os.environ.get("STUB_DURING")
if hook: os.system(hook)
'''


def at(text):
    return str(int(datetime.fromisoformat(text).replace(tzinfo=ZoneInfo('Europe/Amsterdam')).timestamp()))


def git(*args, cwd):
    return subprocess.run(['git', '-c', 'user.name=t', '-c', 'user.email=t@t', *args],
                          cwd=cwd, check=True, capture_output=True, text=True).stdout


class Box:
    def __init__(self, tmp):
        self.tmp, self.origin, self.clone, self.state = tmp, tmp / 'o.git', tmp / 'clone', tmp / 'state'
        seed = tmp / 'seed'
        (seed / 'scripts').mkdir(parents=True)
        (seed / 'data').mkdir()
        (seed / 'docs').mkdir()
        shutil.copy(SCRIPTS / 'run_collection.sh', seed / 'scripts')
        (seed / 'scripts' / 'published_feeds.txt').write_text('gas_flows\n')
        (seed / 'scripts' / 'detect_schema_drift.py').write_text(
            'import os, sys\nm = os.environ["STUB"]\n'
            'if m == "drift": print("::error::drift")\nsys.exit({"drift": 1, "gatecrash": 1}.get(m, 0))')
        (seed / 'scripts' / 'report_span_shortfall.py').write_text(
            'import os; open(os.environ["GITHUB_OUTPUT"], "a").write("shortfalls=0\\nchecked=true\\n")')
        (seed / 'data_fetcher.py').write_text(FETCHER)
        (seed / 'requirements.lock').write_text('x')
        (seed / 'data' / 'data_quality_report.json').write_text(self.report('2026-12-10', 192))
        (seed / 'data' / 'gas_flows.json').write_text('old')
        (seed / 'docs' / 'gas_flows.json').write_text('old')
        (seed / 'data' / '_shape_observations.jsonl').write_text('')
        git('init', '-q', '-b', 'main', cwd=seed)
        git('add', '-A', cwd=seed)
        git('commit', '-qm', 'seed', cwd=seed)
        git('clone', '-q', '--bare', str(seed), str(self.origin), cwd=tmp)
        git('clone', '-q', '--no-hardlinks', str(self.origin), str(self.clone), cwd=tmp)
        self.seed_rev = git('rev-parse', 'main', cwd=self.origin).strip()
        self.other = tmp / 'other'
        git('clone', '-q', str(self.origin), str(self.other), cwd=tmp)
        (self.clone / '.git' / 'edh-collector').touch()
        venv = tmp / 'venv'
        (venv / 'bin').mkdir(parents=True)
        (venv / 'bin' / 'python').symlink_to(sys.executable)
        (venv / '.lock_sum').write_text(hashlib.sha256(b'x').hexdigest())
        (tmp / 'env').write_text("ENTSOE_API_KEY='sekrit'\n")
        (tmp / 'env').chmod(0o600)

    @staticmethod
    def report(slot, points):
        return json.dumps({'slot_date': slot, 'overall_status': 'info', 'dataset_reports': [
            {'dataset_name': 'entsoe', 'data_points': points, 'status': 'info'}]})

    def run(self, mode='ok', now='2026-12-11T19:30', *args, **extra):
        env = {**os.environ, 'EDH_DIR': str(self.clone), 'EDH_URL': str(self.origin),
               'EDH_STATE_DIR': str(self.state), 'EDH_ENV_FILE': str(self.tmp / 'env'),
               'EDH_VENV': str(self.tmp / 'venv'), 'EDH_NOTIFY': '/nonexistent',
               'EDH_PUSH_BACKOFF': '0', 'EDH_VENV_PROBE': 'pass', 'EDH_NOW': at(now), 'STUB': mode, **extra}
        if 'EDH_SLOT' not in extra:
            env.pop('EDH_SLOT', None)
        return subprocess.run(['bash', str(SCRIPTS / 'run_collection.sh'), *args],
                              env=env, capture_output=True, text=True)

    def push_other(self, path, text, msg='other'):
        git('pull', '-q', cwd=self.other)
        (self.other / path).write_text(text)
        git('add', '-A', cwd=self.other)
        git('commit', '-qm', msg, cwd=self.other)
        git('push', '-q', cwd=self.other)

    def during(self, path, text):
        """Shell that pushes a competing commit while the collection runs."""
        return (f"cd {self.other} && git pull -q && printf '%s' '{text}' > {path} && git add -A && "
                f"git -c user.name=t -c user.email=t@t commit -qm competing && git push -q")

    def show(self, path):
        return git('show', f'main:{path}', cwd=self.origin)

    def subjects(self):
        return git('log', '--format=%s', 'main', cwd=self.origin).splitlines()

    def published(self):
        return 'Update energy data' in self.subjects()

    @property
    def status(self):
        return (self.state / 'last_status').read_text()


@pytest.fixture
def box(tmp_path):
    return Box(tmp_path)


def test_publishes_then_skips(box):
    p = box.run()
    assert p.returncode == 0, p.stdout + p.stderr
    assert json.loads(box.show('data/data_quality_report.json'))['slot_date'] == SLOT
    assert box.show('docs/gas_flows.json').startswith('fresh')
    assert 'sekrit' not in p.stdout + p.stderr + git('log', '-p', 'main', '--not', box.seed_rev, cwd=box.origin)
    n = len(box.subjects())
    assert 'already published' in box.run(now='2026-12-12T04:30').stdout
    assert len(box.subjects()) == n


def test_no_publish_pushes_nothing(box):
    assert box.run('ok', '2026-12-11T19:30', '--no-publish').returncode == 0
    assert box.subjects() == ['seed']


@pytest.mark.parametrize('now,slot', [
    ('2026-12-11T19:29', '2026-12-10'), ('2026-12-11T19:30', '2026-12-11'),
    ('2026-12-12T00:10', '2026-12-11'), ('2027-01-01T04:30', '2026-12-31'),
    ('2027-03-28T04:30', '2027-03-27'), ('2027-03-28T19:30', '2027-03-28'),   # clocks forward
    ('2027-10-31T19:29', '2027-10-30'), ('2027-10-31T19:30', '2027-10-31')])  # clocks back
def test_slot_follows_the_dutch_clock(box, now, slot):
    assert f'slot {slot},' in box.run('ok', now, '--no-publish').stdout


@pytest.mark.parametrize('mode', ['crash', 'noreport', 'wrongday', 'critical', 'gatecrash'])
def test_bad_collection_is_never_published_and_retries(box, mode):
    p = box.run(mode)
    assert p.returncode == 1 and not box.published()
    assert not box.status.startswith('OK')
    assert box.run('ok', '2026-12-11T20:30').returncode == 0 and box.published()


def test_drift_block_ends_the_slot_but_not_the_next(box):
    assert box.run('drift').returncode == 1
    p = box.run('ok', '2026-12-11T20:30')
    assert p.returncode == 1 and 'blocked' in box.status and not box.published()
    assert 'Record shape observation' in box.subjects()
    assert box.run('ok', '2026-12-12T19:30').returncode == 0 and box.published()


def test_short_entsoe_is_held_then_published_once_with_an_alarm(box):
    assert box.run(STUB_POINTS='96').returncode == 0 and not box.published()
    p = box.run('ok', '2026-12-12T04:30', STUB_POINTS='96')
    assert p.returncode == 1 and box.published() and 'SHORT' in box.status
    n = box.subjects().count('Update energy data')
    assert box.run('ok', '2026-12-12T08:30', STUB_POINTS='96').returncode == 1
    assert box.subjects().count('Update energy data') == n
    assert box.run('ok', '2026-12-12T12:30').returncode == 0
    assert box.subjects().count('Update energy data') == n + 1


def test_unrelated_push_during_the_run_is_replayed(box):
    p = box.run(STUB_DURING=box.during('README', 'hi'))
    assert p.returncode == 0 and box.published() and 'competing' in box.subjects(), p.stdout


def test_competing_publish_is_never_overwritten(box):
    theirs = box.report(SLOT, 192)
    p = box.run(STUB_DURING=box.during('data/data_quality_report.json', theirs))
    assert p.returncode == 0 and box.show('data/data_quality_report.json') == theirs


@pytest.mark.parametrize('break_it', [
    lambda g: (g / 'index.lock').touch(),
    lambda g: (g / 'HEAD.lock').touch(),
    lambda g: (g / 'refs' / 'remotes' / 'origin' / 'main.lock').touch(),
    lambda g: (g / 'rebase-merge').mkdir(),
    lambda g: (g / 'index').write_bytes(b''),
    lambda g: (g / 'HEAD').write_bytes(b''),
    lambda g: [o.chmod(0o600) or o.write_bytes(b'') for o in (g / 'objects').glob('??/*')],
])
def test_survives_power_cut_damage(box, break_it):
    break_it(box.clone / '.git')
    p = box.run()
    assert p.returncode == 0 and box.published(), p.stdout + (box.state / 'collect.log').read_text()


def test_missing_clone_is_recreated(box):
    shutil.rmtree(box.clone)
    assert box.run().returncode == 0 and box.published()


def test_refuses_a_clone_that_is_not_its_own(box):
    (box.clone / '.git' / 'edh-collector').unlink()
    (box.clone / 'data' / 'mine.json').write_text('{}')
    assert box.run().returncode == 1 and (box.clone / 'data' / 'mine.json').exists()


def test_unexpected_stop_never_reports_the_last_ok(box):
    assert box.run().returncode == 0 and box.status.startswith('OK')
    hook = box.clone / '.git' / 'hooks' / 'commit-msg'
    hook.parent.mkdir(exist_ok=True)
    hook.write_text('#!/bin/sh\nexit 1\n')   # the commit fails outside any die()
    hook.chmod(0o700)
    assert box.run('ok', '2026-12-12T19:30').returncode == 1
    assert box.status.startswith('stopped unexpectedly')


def test_block_is_on_disk_before_the_observation_is_public(box):
    hook = box.origin / 'hooks' / 'pre-receive'
    hook.write_text(f'#!/bin/sh\ntest -s {box.state}/blocked || touch {box.tmp}/too_early\n')
    hook.chmod(0o700)
    box.run('drift')
    assert not (box.tmp / 'too_early').exists() and 'Record shape observation' in box.subjects()


def test_inherited_slot_cannot_skip_the_guards(box):
    assert box.run().returncode == 0
    env_slot = box.run('ok', '2026-12-12T04:30', EDH_SLOT='2026-12-11')
    assert 'already published' in env_slot.stdout


@pytest.mark.parametrize('second,mails', [('same', 1), ('different', 2)])
def test_alert_mutes_repeats_but_not_a_new_failure(tmp_path, second, mails):
    sent = tmp_path / 'sent'
    notify = tmp_path / 'notify.py'
    notify.write_text(f"import sys; open({str(sent)!r}, 'a').write('x'); print('SENT: ok')")
    for text in ('same', second):
        (tmp_path / 'last_status').write_text(text + '\n')
        subprocess.run(['bash', str(SCRIPTS / 'collection_alert.sh')], check=True,
                       env={**os.environ, 'EDH_STATE_DIR': str(tmp_path), 'EDH_NOTIFY': str(notify)})
    assert sent.read_text() == 'x' * mails


def test_failed_fetch_does_not_cost_a_sound_clone(box):
    git('remote', 'set-url', 'origin', '/nonexistent', cwd=box.clone)
    (box.clone / '.git' / 'keep').touch()
    assert box.run().returncode == 1 and (box.clone / '.git' / 'keep').exists()


def test_the_collector_gets_a_tennet_cache_that_survives_the_clone_reset(box):
    seen = box.tmp / 'seen'
    assert box.run(STUB_DURING=f'printf %s "$EDH_TENNET_CACHE" > {seen}').returncode == 0
    assert seen.read_text() == str(box.state / 'tennet_day.json')


def test_the_collector_gets_a_capacity_cache_that_survives_the_clone_reset(box):
    seen = box.tmp / 'seen'
    assert box.run(STUB_DURING=f'printf %s "$EDH_CAPACITY_CACHE" > {seen}').returncode == 0
    assert seen.read_text() == str(box.state / 'capacity_evening.json')


def test_each_different_field_drift_is_mailed_once(box):
    """The note always says just "field drift", so the detail decides whether it is news:
    a second loss, or the recovery, on the next slot went unmailed (2026-12-27)."""
    box.push_other('scripts/detect_schema_drift.py',
                   'import os\nopen(os.environ["GITHUB_OUTPUT"], "a").write('
                   '"field_drift=" + os.environ.get("STUB_DRIFT", "") + "\\n")\n')
    mails, notify = box.tmp / 'mails', box.tmp / 'notify.py'
    mails.write_text('')
    notify.write_text(f'import sys\nopen({str(mails)!r}, "a").write(sys.stdin.read() + "=====")\n'
                      'print("SENT: ok")\n')
    counts = []
    for day, drift in enumerate(('DE_LU dropped solar', 'DE_LU dropped solar', 'DE_LU dropped wind',
                                 'DE_LU restored solar', '', 'DE_LU restored solar'), start=11):
        p = box.run(now=f'2026-12-{day}T19:30', EDH_NOTIFY=str(notify), STUB_DRIFT=drift)
        assert p.returncode == 0, p.stdout + p.stderr
        counts.append(mails.read_text().count('====='))
    assert counts == [1, 1, 2, 3, 3, 4]
    assert 'DE_LU restored solar' in mails.read_text()


def test_an_unchanged_gap_is_mailed_again_after_a_week(box):
    box.push_other('scripts/detect_schema_drift.py',
                   'import os\nopen(os.environ["GITHUB_OUTPUT"], "a").write('
                   '"field_drift=" + os.environ.get("STUB_DRIFT", "") + "\\n")\n')
    mails, notify = box.tmp / 'mails', box.tmp / 'notify.py'
    mails.write_text('')
    notify.write_text(f'import sys\nopen({str(mails)!r}, "a").write(sys.stdin.read() + "=====")\n'
                      'print("SENT: ok")\n')
    counts = []
    for day, drift, age_days in ((11, 'load: missing X', 0), (12, 'load: missing X', 6),
                                 (13, 'load: missing X', 7), (14, 'load: missing X', 1),
                                 (15, '', 0), (16, '', 8)):
        last = box.state / 'last_notes'
        if last.exists():
            then = time.time() - age_days * 86400
            os.utime(last, (then, then))
        p = box.run(now=f'2026-12-{day}T19:30', EDH_NOTIFY=str(notify), STUB_DRIFT=drift)
        assert p.returncode == 0, p.stdout + p.stderr
        counts.append(mails.read_text().count('====='))
    assert counts == [1, 1, 2, 2, 2, 2]


def test_the_collection_lets_the_gate_record(box):
    """Without --record the known shapes never move, and nothing would say so."""
    box.push_other('scripts/detect_schema_drift.py',
                   f'import sys\nopen({str(box.tmp / "argv")!r}, "w").write(" ".join(sys.argv))\n')
    assert box.run().returncode == 0
    assert '--record' in (box.tmp / 'argv').read_text()
    workflow = (SCRIPTS.parent / '.github' / 'workflows' / 'collect-data.yml').read_text()
    assert '--previous-ref HEAD --record' in workflow
