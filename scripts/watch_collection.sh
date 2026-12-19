#!/usr/bin/env bash
# Runs on situla every morning: mail if EDH's publish for last evening's slot is
# missing or short. It reads only the public report, so it still works when
# sadalsuud is dead. Exits 1 (systemd retries) when it cannot tell, or cannot mail.
set -uo pipefail
URL="${EDH_REPORT_URL:-https://raw.githubusercontent.com/ducroq/energydatahub/main/data/data_quality_report.json}"
NOTIFY="${EDH_NOTIFY:-$HOME/repos/veen-systems/augur/scripts/notify_email.py}"
SECRETS="${EDH_NOTIFY_SECRETS:-$HOME/repos/veen-systems/FluxusSource/config/credentials/secrets.ini}"
WANT="${EDH_WANT_SLOT:-$(TZ=Europe/Amsterdam date -d yesterday +%F)}"
report="$(curl -fsS -m 30 "$URL")" || { echo "cannot reach GitHub; will retry"; exit 1; }
read -r slot points <<< "$(jq -r '"\(.slot_date // "none") \(first(.dataset_reports[]? | select(.dataset_name == "entsoe") | .data_points) // 0)"' <<< "$report" 2>/dev/null)"
slot="${slot:-none}"; points="${points:-0}"
if [[ ! "$slot" < "$WANT" && "$slot" != none && "$points" -ge 184 ]]; then
    echo "OK: slot $slot, entsoe $points points"; exit 0
fi
# Not `tee /dev/stderr`: under systemd stderr is a socket, which cannot be opened by
# path, so a SENT mail counted as a failure and went out again every 15 minutes.
sent="$(printf 'The newest EDH publish is slot %s (entsoe %s points); expected %s with at least 184.\n\nIs sadalsuud up?  ssh sadalsuud "cat ~/.local/state/edh-collector/last_status; systemctl list-timers edh-collect.timer"\n' \
    "$slot" "$points" "$WANT" | python3 "$NOTIFY" "[EDH] no complete publish for $WANT" --secrets "$SECRETS")" || { echo "$sent"; exit 1; }
echo "$sent"
grep -q '^SENT:' <<< "$sent"
