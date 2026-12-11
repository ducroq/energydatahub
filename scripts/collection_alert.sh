#!/usr/bin/env bash
# OnFailure handler for edh-collect.service: one mail per 12 hours per
# distinct failure, through the
# mail script Augur already uses (no new notification service). Always exits 0.
# Sends the one-line status only, never collect.log: that holds API keys.
set -u
STATE_DIR="${EDH_STATE_DIR:-$HOME/.local/state/edh-collector}"
NOTIFY="${EDH_NOTIFY:-$HOME/local_dev/augur/scripts/notify_email.py}"
MARK="$STATE_DIR/last_alert"
NOW="$(head -c 400 "$STATE_DIR/last_status" 2>/dev/null || echo 'no status recorded')"
[ -n "$(find "$MARK" -mmin -720 2>/dev/null)" ] && [ "$(cat "$MARK")" = "$NOW" ] && exit 0
R=$(printf '%s\n\n%s\n%s\n' \
    "EDH's collection on sadalsuud failed: $NOW" \
    "It retries through the night and the next day, unless the drift gate blocked it." \
    "Private log (contains API keys): sadalsuud:$STATE_DIR/collect.log" \
    | python3 "$NOTIFY" "[EDH] collection FAILED on sadalsuud" 2>&1)
case "$R" in SENT:*) printf '%s\n' "$NOW" > "$MARK" ;; *) echo "$R" ;; esac
exit 0
