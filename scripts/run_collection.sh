#!/usr/bin/env bash
# One EDH collection run on sadalsuud: the port of collect-data.yml's shell.
#
#   run_collection.sh               collect and publish this slot, if still needed
#   run_collection.sh --no-publish  collect and run the gates; commit and push nothing
#
# SLOT. The day's slot opens at 19:30 Dutch time, once the evening wind, solar and
# load forecasts are out (at 14:30 they were short). edh-collect.timer retries
# through the night; a slot already published complete exits at once.
# COLLECTION_DATE = the slot's date.
#
# SHORT ENTSO-E (<184 points). Held back and retried until 04:00, then published
# with a failing exit code so the alert mail goes out. A slot published short is
# only republished with more points: each publish advances the upstream-empty streak.
#
# TENNET. 8 balance-delta calls a day, a run needs 6-7: a complete day is kept in
# STATE_DIR/tennet_day.json, so a retry of a held slot does not fetch it again.
#
# DRIFT BLOCK. Ends the slot: a person has to look (drift.out names what changed).
# After a fix, delete STATE_DIR/blocked to collect that slot again.
#
# INSTALLED COPY. systemd starts ~/.local/share/edh-collector/bin/, which re-execs
# the branch's version, so a damaged or missing clone can be replaced.
#
# ⚠️ Every run does `git reset --hard` and `git clean` in EDH_DIR. It must be the
# collector's OWN clone, proven by the marker file .git/edh-collector. Never point
# it at ~/local_dev/energydatahub, which Augur's daily job pulls.
#
# LOGS ARE PRIVATE. data_fetcher logs API keys in request URLs, and nothing masks
# them here as Actions did. Never paste collect.log into an issue.
set -euo pipefail
umask 077
export PATH="$HOME/.local/bin:$PATH"

EDH_DIR="${EDH_DIR:-$HOME/local_dev/edh-collector}"
EDH_URL="${EDH_URL:-git@github.com:ducroq/energydatahub.git}"
VENV="${EDH_VENV:-$HOME/.local/share/edh-collector/venv}"
ENV_FILE="${EDH_ENV_FILE:-$HOME/.config/edh-collector/env}"
STATE_DIR="${EDH_STATE_DIR:-$HOME/.local/state/edh-collector}"
NOTIFY="${EDH_NOTIFY:-$HOME/local_dev/augur/scripts/notify_email.py}"
BRANCH="${EDH_BRANCH:-main}"
PUSH_BACKOFF="${EDH_PUSH_BACKOFF:-20}"
COMPLETE_POINTS=184            # entsoe D+D+1 = 192 (188/196 at DST); one day <= 100
COLLECT_TIMEOUT="${EDH_COLLECT_TIMEOUT:-45m}"
LOG="$STATE_DIR/collect.log"
STATUS="$STATE_DIR/last_status"

PUBLISH=1
case "${1:-}" in
    --no-publish) PUBLISH=0 ;;
    "") ;;
    *) echo "usage: $0 [--no-publish]" >&2; exit 2 ;;
esac

mkdir -p "$STATE_DIR"
# EDH_SLOT marks our own re-exec; only believe it from a process holding the lock.
[ "$(readlink "/proc/$$/fd/9" 2>/dev/null)" = "$(realpath "$STATE_DIR")/lock" ] || unset EDH_SLOT
if [ -z "${EDH_SLOT:-}" ]; then
    exec 9> "$STATE_DIR/lock"
    flock -n 9 || { echo "another collection is running"; exit 0; }
    if [ -f "$LOG" ] && [ "$(stat -c %s "$LOG")" -gt 20000000 ]; then mv -f "$LOG" "$LOG.1"; fi
fi

# say: safe to show anywhere (journal, alert mail). Never pass it command output.
say() { echo "$(date -u +%FT%TZ) $*" | tee -a "$LOG"; }
settled=0
die() { settled=1; say "FAILED: $*"; echo "$*" > "$STATUS"; exit 1; }
done_ok() { settled=1; say "$*"; echo "OK: $*" > "$STATUS"; exit 0; }
quiet() { settled=1; echo "$*"; exit 0; }     # nothing to do: leave the last status alone
on_exit() {
    local rc=$?
    [ "$settled" = 1 ] || [ "$rc" = 0 ] || echo "stopped unexpectedly (exit $rc, line ${1:-?})" > "$STATUS"
}
trap 'on_exit $LINENO' EXIT

# ---- the slot, by the Dutch wall clock (so right on clock-change days too) --
if [ -n "${EDH_SLOT:-}" ]; then
    SLOT="$EDH_SLOT"
else
    read -r today hhmm <<< "$(TZ=Europe/Amsterdam date -d "@${EDH_NOW:-$(date +%s)}" '+%F %H%M')"
    if [ "$((10#$hhmm))" -ge 1930 ]; then SLOT="$today"; else SLOT="$(date -u -d "$today 12:00 UTC - 1 day" +%F)"; fi
fi

# ---- the clone: repaired, or replaced, after a power cut -------------------
clone_fresh() {
    say "cloning EDH afresh"
    rm -rf "$EDH_DIR.new"
    timeout 1800 git clone --quiet --branch "$BRANCH" "$EDH_URL" "$EDH_DIR.new" >> "$LOG" 2>&1 || return 1
    touch "$EDH_DIR.new/.git/edh-collector"
    sync -f "$EDH_DIR.new"
    # Renames, so a power cut here leaves a whole clone or none, never half of one.
    rm -rf "$EDH_DIR.old"
    [ ! -e "$EDH_DIR" ] || mv "$EDH_DIR" "$EDH_DIR.old"
    mv "$EDH_DIR.new" "$EDH_DIR"
    rm -rf "$EDH_DIR.old"
}
sync_clone() {
    # We hold the lock, so no collector git is running: any lock file is a leftover.
    find "$EDH_DIR/.git" -name '*.lock' -type f -delete 2>/dev/null || true
    rm -rf "$EDH_DIR/.git/rebase-merge" "$EDH_DIR/.git/rebase-apply"
    git -C "$EDH_DIR" config core.fsync all \
        && timeout 180 git -C "$EDH_DIR" fetch --quiet origin "$BRANCH" \
        && git -C "$EDH_DIR" reset --quiet --hard "origin/$BRANCH" \
        && git -C "$EDH_DIR" clean -fdxq -- data docs
}
if [ -z "${EDH_SLOT:-}" ]; then
    if [ -e "$EDH_DIR" ] && [ ! -f "$EDH_DIR/.git/edh-collector" ]; then
        die "$EDH_DIR is not the collector's own clone (no .git/edh-collector marker)"
    fi
    if [ ! -e "$EDH_DIR" ] || ! { sync_clone || { sleep 10; sync_clone; }; } >> "$LOG" 2>&1; then
        if ! timeout 60 git ls-remote "$EDH_URL" HEAD >> "$LOG" 2>&1; then
            # No internet is an outage, not a failure: leave it to the next run.
            curl -sS -m 20 -o /dev/null https://web-api.tp.entsoe.eu 2>/dev/null || quiet "no internet; leaving it to the next run"
            die "the internet works, but GitHub is down or refuses git access"
        fi
        # A slow line must not cost a sound clone.
        if [ -e "$EDH_DIR" ] && git -C "$EDH_DIR" fsck --connectivity-only >> "$LOG" 2>&1 \
                && git -C "$EDH_DIR" status --porcelain >> "$LOG" 2>&1; then
            die "could not fetch EDH from GitHub"
        fi
        clone_fresh || die "could not repair or replace the clone"
    fi
fi
cd "$EDH_DIR"

published_state() {  # -> "<slot_date> <entsoe points>" from the report on the remote branch
    git show "origin/$BRANCH:data/data_quality_report.json" 2>/dev/null | jq -r \
        '"\(.slot_date // "none") \(first((.dataset_reports // [])[] | select(.dataset_name == "entsoe") | .data_points) // 0)"' 2>/dev/null \
        || echo "unreadable 0"
}
# slot_done [points]: is this slot published, complete or with at least that many points?
slot_done() {
    local slot points
    read -r slot points <<< "$(published_state)"
    [[ "$slot" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && "$points" =~ ^[0-9]+$ ]] || return 1
    [[ "$slot" > "$SLOT" ]] && return 0
    [ "$slot" = "$SLOT" ] && [ "$points" -ge "${1:-$COMPLETE_POINTS}" ]
}
if [ -z "${EDH_SLOT:-}" ]; then
    if [ "$PUBLISH" = 1 ]; then
        slot_done && quiet "slot $SLOT is already published complete"
        [ "$(cat "$STATE_DIR/blocked" 2>/dev/null)" != "$SLOT" ] || die "slot $SLOT was blocked by the schema-drift gate; no more tries for this slot"
        say "slot $SLOT: collecting"
        echo "slot $SLOT: started, and did not finish" > "$STATUS"
    fi
    EDH_SLOT="$SLOT" exec /bin/bash "$EDH_DIR/scripts/run_collection.sh" "$@"
fi

# ---- environment: rebuilt only when the lockfile changes -------------------
[ -f "$ENV_FILE" ] || die "no key file at $ENV_FILE"
[ "$(stat -c %a "$ENV_FILE")" = 600 ] || die "$ENV_FILE must be mode 600"
LOCK_SUM="$(sha256sum requirements.lock | cut -d' ' -f1)"
if ! "$VENV/bin/python" -c "${EDH_VENV_PROBE:-import aiohttp, cryptography, entsoe, holidays, pandas, yfinance}" >> "$LOG" 2>&1 \
        || [ "$(cat "$VENV/.lock_sum" 2>/dev/null)" != "$LOCK_SUM" ]; then
    say "building the Python 3.12 environment"
    { uv venv --quiet --clear --managed-python --python 3.12 "$VENV" \
        && uv pip install --quiet --python "$VENV/bin/python" -r requirements.lock; } >> "$LOG" 2>&1 \
        || die "could not build the Python environment"
    echo "$LOCK_SUM" > "$VENV/.lock_sum"
fi
PY="$VENV/bin/python"

# ---- collect and gate (order as in collect-data.yml) -----------------------
# The checkout holds yesterday's report and feeds. Remove the report, so that a
# run which wrote none cannot pass the gate on the old one.
STAMP="$STATE_DIR/run_started"; touch "$STAMP"
rm -f data/data_quality_report.json
RC=0
# Keys reach this one process only. TZ=UTC: file names and report timestamps are
# compared as strings downstream, and Actions wrote them in UTC.
( set -a; . "$ENV_FILE"; set +a
  export TZ=UTC COLLECTION_DATE="$SLOT" EDH_TENNET_CACHE="$STATE_DIR/tennet_day.json" EDH_CAPACITY_CACHE="$STATE_DIR/capacity_evening.json"; unset NETLIFY_BUILD_HOOK
  exec timeout -k 60 "$COLLECT_TIMEOUT" "$PY" data_fetcher.py ) >> "$LOG" 2>&1 || RC=$?
[ "$RC" = 0 ] || die "slot $SLOT: data_fetcher.py exited $RC"

REPORT=data/data_quality_report.json
[ -f "$REPORT" ] || die "slot $SLOT: the collection wrote no quality report"
jq -e --arg s "$SLOT" '.slot_date == $s and (.dataset_reports | type == "array" and length > 0)' "$REPORT" > /dev/null 2>&1 \
    || die "slot $SLOT: the quality report is malformed or for another day"
overall="$(jq -r '.overall_status // "missing"' "$REPORT")"
[ "$overall" != missing ] || die "slot $SLOT: the quality report has no status"
[ "$overall" != critical ] || die "slot $SLOT: data quality is critical: $(jq -r '[.dataset_reports[] | select(.status == "critical") | .dataset_name] | join(", ")' "$REPORT")"
points="$(jq -r 'first(.dataset_reports[] | select(.dataset_name == "entsoe") | .data_points) // 0' "$REPORT")"
[[ "$points" =~ ^[0-9]+$ ]] || points=0

FEEDS=$(<scripts/published_feeds.txt)
missing=""
for f in $FEEDS; do [ "data/$f.json" -nt "$STAMP" ] || missing="$missing $f"; done
[ -z "$missing" ] || say "not refreshed this run:$missing"

GITHUB_OUTPUT="$STATE_DIR/outputs"; export GITHUB_OUTPUT; : > "$GITHUB_OUTPUT"
out() { sed -n "s/^$1=//p" "$GITHUB_OUTPUT" | tail -1; }

export GIT_AUTHOR_NAME="EDH collector" GIT_AUTHOR_EMAIL="action@github.com"
export GIT_COMMITTER_NAME="$GIT_AUTHOR_NAME" GIT_COMMITTER_EMAIL="$GIT_AUTHOR_EMAIL"
# push_head: push HEAD; on a rejection replay our commit on the new tip. Never
# force. If the slot was published elsewhere meanwhile, stop: nothing to add.
push_head() {
    local i
    for i in 1 2 3; do
        timeout 300 git push --quiet origin "HEAD:$BRANCH" >> "$LOG" 2>&1 && return 0
        sleep $((i * PUSH_BACKOFF))
        timeout 120 git fetch --quiet origin "$BRANCH" >> "$LOG" 2>&1 || continue
        # Also true when our own push landed but its answer was lost.
        slot_done "$points" && return 0
        git rebase --quiet "origin/$BRANCH" >> "$LOG" 2>&1 || { git rebase --abort >> "$LOG" 2>&1 || true; return 1; }
    done
    return 1
}

SHORT=0
if [ "$PUBLISH" = 1 ] && [ "$points" -lt "$COMPLETE_POINTS" ]; then
    SHORT=1
    slot_done "$points" && die "slot $SLOT is still short: entsoe $points points, already published"
    hour="$(TZ=Europe/Amsterdam date -d "@${EDH_NOW:-$(date +%s)}" +%H)"
    if [ "$((10#$hour))" -ge 19 ] || [ "$((10#$hour))" -lt 4 ]; then
        done_ok "slot $SLOT: entsoe has only $points points; holding it for the next run"
    fi
fi

# The span report runs first, so a drift block cannot hide it.
"$PY" scripts/report_span_shortfall.py >> "$LOG" 2>&1 || say "the span check failed"
# HEAD is still the previous publish's baseline here: keep this before the commit.
RC=0
"$PY" scripts/detect_schema_drift.py --previous-ref HEAD --record > "$STATE_DIR/drift.out" 2>&1 || RC=$?
cat "$STATE_DIR/drift.out" >> "$LOG"
# Only a verdict ends the slot: a crash of the gate itself is worth another try.
[ "$RC" = 0 ] || grep -q '^::error::' "$STATE_DIR/drift.out" || die "slot $SLOT: the schema-drift gate crashed (exit $RC)"
if [ "$RC" != 0 ] && [ "$PUBLISH" = 1 ]; then echo "$SLOT" > "$STATE_DIR/blocked"; sync -f "$STATE_DIR/blocked"; fi
# The observation goes out whatever the gate says (#43; the span check reads it), after a
# block is on disk. A failed push of it must not cost the publish.
if [ "$PUBLISH" = 1 ] && [ -f data/_shape_observations.jsonl ]; then
    git add -f data/_shape_observations.jsonl
    if ! git diff --cached --quiet; then
        # One plain push: the collected files are still uncommitted, so this is no
        # place to rebase. If refused, the commit goes out with the data.
        { git commit --quiet -m "Record shape observation" \
            && timeout 300 git push --quiet origin "HEAD:$BRANCH"; } >> "$LOG" 2>&1 \
            || say "could not push the shape observation yet"
    fi
fi
[ "$RC" = 0 ] || die "slot $SLOT was blocked by the schema-drift gate; no more tries for this slot"
field_drift="$(out field_drift)"; shortfalls="$(out shortfalls)"; checked="$(out checked)"
notes=""
[ -z "$field_drift" ] || notes="$notes [NOTE: field drift]"
[ -z "$shortfalls" ] || [ "$shortfalls" = 0 ] || notes="$notes [NOTE: $shortfalls span shortfalls]"
[ "$checked" = true ] || notes="$notes [NOTE: spans not checked]"
# Issues recurring for PERSISTENT_ISSUE_RUNS slots or more, any feed
# (utils/data_quality.py). Keys only in the note, so it mails once per change.
persistent="$(jq -r '[.persistent_issues[]?.key] | join(", ")' "$REPORT" 2>/dev/null || true)"
persistent_detail="$(jq -r '.persistent_issues[]? | "  \(.key): \(.runs) slots in a row, since \(.first_seen)"' "$REPORT" 2>/dev/null || true)"
[ -z "$persistent" ] || notes="$notes [NOTE: persistent: $persistent]"

if [ "$PUBLISH" = 0 ]; then
    done_ok "no-publish test passed: slot $SLOT, entsoe $points points, overall $overall$notes"
fi

# ---- publish ---------------------------------------------------------------
mkdir -p docs
for f in $FEEDS; do [ ! -f "data/$f.json" ] || cp "data/$f.json" docs/; done
git add -f data/*.json docs/*.json
if git diff --cached --quiet; then die "slot $SLOT: the collection changed nothing"; fi
# Augur's gate greps for '^Update energy data': keep the subject's first words.
git commit --quiet -m "Update energy data$notes" -m "Slot $SLOT, collected on sadalsuud.${missing:+ Not refreshed:$missing.}${field_drift:+ Field drift: $field_drift}" >> "$LOG" 2>&1
push_head || die "slot $SLOT: could not push the data"

# Mail the notes once per change: nobody reads EDH's commit subjects. The field-drift
# note is always the same words, so its detail counts as part of the note.
news="$notes${field_drift:+ $field_drift}"
# Notes that stay the same are mailed again after a week: a gap must not go quiet.
if [ "$news" != "$(cat "$STATE_DIR/last_notes" 2>/dev/null)" ] \
        || { [ -n "$notes" ] && [ -n "$(find "$STATE_DIR/last_notes" -mmin +9900 2>/dev/null)" ]; }; then
    if [ -z "$notes" ] || printf 'Slot %s was published, with notes:%s\n\n%s\n%s\n' "$SLOT" "$notes" "$field_drift" "$persistent_detail" \
            | timeout 60 python3 "$NOTIFY" "[EDH] published with notes" 2>> "$LOG" | grep -q '^SENT:'; then
        printf '%s' "$news" > "$STATE_DIR/last_notes"
    fi
fi

# In a subshell: this takes one value from the key file and keeps nothing.
hook="$( (. "$ENV_FILE"; printf '%s' "${NETLIFY_BUILD_HOOK:-}") 2>/dev/null || true)"
if [ -n "$hook" ]; then
    # URL on stdin: it is a secret, and argv is world-readable.
    printf 'url = "%s"\n' "$hook" | curl -fsS -m 30 --retry 3 -o /dev/null -X POST -d '{}' -K - >> "$LOG" 2>&1 \
        || say "the dashboard rebuild hook failed"
fi
[ "$SHORT" = 0 ] || die "slot $SLOT was published SHORT: entsoe $points points"
done_ok "published slot $SLOT: entsoe $points points, overall $overall$notes"
