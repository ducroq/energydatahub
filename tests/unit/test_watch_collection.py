"""scripts/watch_collection.sh, with its output on a socket as under systemd."""
import json
import os
import socket
import subprocess
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / 'scripts' / 'watch_collection.sh'


@pytest.mark.parametrize('slot,points,mailer,rc,mails', [
    ('2026-12-18', 96, "print('SENT: ok')", 0, 1),                  # short: one mail, no retry
    ('2026-12-17', 192, "print('SENT: ok')", 0, 1),                 # missing
    ('2026-12-18', 192, "print('SENT: ok')", 0, 0),                 # complete
    ('2026-12-18', 96, "print('FAILED: smtp')", 1, 1),              # not sent: retry
    ('2026-12-18', 96, "print('SENT: ok'); raise SystemExit(1)", 1, 1),
])
def test_exit_code_follows_the_mail(tmp_path, slot, points, mailer, rc, mails):
    report, sent, notify = tmp_path / 'r.json', tmp_path / 'sent', tmp_path / 'n.py'
    report.write_text(json.dumps({'slot_date': slot, 'dataset_reports': [
        {'dataset_name': 'entsoe', 'data_points': points}]}))
    notify.write_text(f"open({str(sent)!r}, 'a').write('x')\n{mailer}\n")
    ours, theirs = socket.socketpair()
    with ours, theirs:
        done = subprocess.run(['bash', str(SCRIPT)], stdout=theirs, stderr=theirs, env={
            **os.environ, 'EDH_REPORT_URL': report.as_uri(), 'EDH_NOTIFY': str(notify),
            'EDH_NOTIFY_SECRETS': 'x', 'EDH_WANT_SLOT': '2026-12-18'})
    assert done.returncode == rc
    assert (len(sent.read_text()) if sent.exists() else 0) == mails
