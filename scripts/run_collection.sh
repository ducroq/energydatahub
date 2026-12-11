#!/usr/bin/env bash
# One EDH collection run on sadalsuud: the port of collect-data.yml's shell.
#
#   run_collection.sh               collect and publish this slot, if still needed
#   run_collection.sh --no-publish  collect and run the gates; commit and push nothing
#
# SLOT. The day's slot opens at 14:30 Dutch time. edh-collect.timer fires hourly
# and at boot; a slot already published complete exits at once, so a retry or a
# reboot catch-up needs no state of its own. COLLECTION_DATE = the slot's date.
#
# ⚠️ Every run does `git reset --hard` and `git clean` in EDH_DIR: a failed run
# leaves files that `git add -f data/*.json` would publish next time. EDH_DIR must
# be the collector's OWN clone, proven by the marker file .git/edh-collector.
# Never point it at ~/local_dev/energydatahub, which Augur's daily job pulls.
#
# LOGS ARE PRIVATE. data_fetcher logs at DEBUG with API keys in request URLs, and
# nothing masks them here as Actions did. Never paste collect.log into an issue.
set -euo pipefail
umask 077
export PATH="$HOME/.local/bin:$PATH"

EDH_DIR="${EDH_DIR:-$HOME/local_dev/edh-collector}"
VENV="${EDH_VENV:-$HOME/.local/share/edh-collector/venv}"
ENV_FILE="${EDH_ENV_FILE:-$HOME/.config/edh-collector/env}"
STATE_DIR="${EDH_STATE_DIR:-$HOME/.local/state/edh-collector}"
BRANCH="${EDH_BRANCH:-main}"
MAX_ATTEMPTS="${EDH_MAX_ATTEMPTS:-6}"
COMPLETE_POINTS=184            # same threshold as collect-data.yml's slot-guard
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
# say: safe to show anywhere (journal, alert mail). Never pass it command output.
say() { echo "$(date -u +%FT%TZ) $*" | tee -a "$LOG"; }
die() { say "FAILED: $*"; echo "$*" > "$STATUS"; exit 1; }
done_ok() { say "$*"; echo "OK: $*" > "$STATUS"; exit 0; }

if [ -z "${EDH_REEXEC:-}" ]; then
    exec 9> "$STATE_DIR/lock"
    flock -n 9 || { echo "another collection is running"; exit 0; }
fi
if [ -f "$LOG" ] && [ "$(stat -c %s "$LOG")" -gt 20000000 ]; then mv -f "$LOG" "$LOG.1"; fi

[ -f "$EDH_DIR/.git/edh-collector" ] || die "$EDH_DIR is not the collector's own clone (no .git/edh-collector marker)"
cd "$EDH_DIR"
# A power cut can leave this behind; we hold the lock, so no git is running here.
rm -f .git/index.lock

# No internet is an outage, not a failed attempt: leave it to the next hourly run.
if ! timeout 120 git fetch --quiet origin "$BRANCH" >> "$LOG" 2>&1; then
    if curl -fsS -m 20 -o /dev/null https://github.com 2>/dev/null; then
        die "git fetch failed although GitHub is reachable (damaged clone, or the SSH key was refused)"
    fi
    say "no internet; leaving it to the next run"
    exit 0
fi

# ---- slot guard ------------------------------------------------------------
SLOT="$(TZ=Europe/Amsterdam date -d '14 hours ago 30 minutes ago' +%F)"
published_state() {  # -> "<slot_date> <entsoe points>" from the report on the remote branch
    git show "origin/$BRANCH:data/data_quality_report.json" 2>/dev/null | jq -r \
        '"\(.slot_date // "none") \(first((.dataset_reports // [])[] | select(.dataset_name == "entsoe") | .data_points) // 0)"' 2>/dev/null \
        || echo "unreadable 0"
}
slot_done() {
    local slot points
    read -r slot points <<< "$(published_state)"
    [[ "$slot" =~ ^[0-9]{4}-[0-9]{2}-[0-9]{2}$ && "$points" =~ ^[0-9]+$ ]] || return 1
    [[ "$slot" > "$SLOT" ]] && return 0
    [ "$slot" = "$SLOT" ] && [ "$points" -ge "$COMPLETE_POINTS" ]
}
ATTEMPTS_FILE="$STATE_DIR/attempts"
if [ "$PUBLISH" = 1 ] && [ -z "${EDH_REEXEC:-}" ]; then
    if slot_done; then echo "slot $SLOT is already published complete"; exit 0; fi
    read -r a_slot a_n 2>/dev/null < <(cat "$ATTEMPTS_FILE" 2>/dev/null) || { a_slot=""; a_n=0; }
    [ "$a_slot" = "$SLOT" ] && [[ "$a_n" =~ ^[0-9]+$ ]] || a_n=0
    if [ "$a_n" -ge "$MAX_ATTEMPTS" ]; then echo "slot $SLOT: $a_n attempts used, giving up until the next slot"; exit 0; fi
    echo "$SLOT $((a_n + 1))" > "$ATTEMPTS_FILE"
    say "slot $SLOT: attempt $((a_n + 1)) of $MAX_ATTEMPTS"
fi

# ---- clean start, then re-exec on the script as it is on the branch --------
git reset --quiet --hard "origin/$BRANCH"
git clean -fdxq -- data docs
if [ -z "${EDH_REEXEC:-}" ]; then
    EDH_REEXEC=1 exec /bin/bash "$EDH_DIR/scripts/run_collection.sh" "$@"
fi

[ -f "$ENV_FILE" ] || die "no key file at $ENV_FILE"
[ "$(stat -c %a "$ENV_FILE")" = 600 ] || die "$ENV_FILE must be mode 600"
set -a; . "$ENV_FILE"; set +a
export COLLECTION_DATE="$SLOT"

# ---- environment: rebuilt only when the lockfile changes -------------------
LOCK_SUM="$(sha256sum requirements.lock | cut -d' ' -f1)"
if [ ! -x "$VENV/bin/python" ] || [ "$(cat "$VENV/.lock_sum" 2>/dev/null)" != "$LOCK_SUM" ]; then
    say "building the Python 3.12 environment"
    { uv venv --quiet --clear --managed-python --python 3.12 "$VENV" \
        && uv pip install --quiet --python "$VENV/bin/python" -r requirements.lock; } >> "$LOG" 2>&1 \
        || die "could not build the Python environment"
    echo "$LOCK_SUM" > "$VENV/.lock_sum"
fi
PY="$VENV/bin/python"

# ---- collect and gate (order as in collect-data.yml) -----------------------
RC=0
timeout -k 60 "$COLLECT_TIMEOUT" "$PY" data_fetcher.py >> "$LOG" 2>&1 || RC=$?
[ "$RC" = 0 ] || die "slot $SLOT: data_fetcher.py exited $RC"

FEEDS=$(<scripts/published_feeds.txt)
missing=""
for f in $FEEDS; do [ -f "data/$f.json" ] || missing="$missing $f"; done
[ -z "$missing" ] || say "missing feeds:$missing"

[ -f data/data_quality_report.json ] || die "slot $SLOT: no quality report"
overall="$(jq -r '.overall_status // "missing"' data/data_quality_report.json)"
[ "$overall" != critical ] || die "slot $SLOT: data quality is critical: $(jq -r '[.dataset_reports[] | select(.status == "critical") | .dataset_name] | join(", ")' data/data_quality_report.json)"

GITHUB_OUTPUT="$STATE_DIR/outputs"; export GITHUB_OUTPUT; : > "$GITHUB_OUTPUT"
out() { sed -n "s/^$1=//p" "$GITHUB_OUTPUT" | tail -1; }

# push_head: push HEAD; on a rejection replay our commit on the new tip. Never force.
# If someone else published meanwhile the replay conflicts and the run fails; the
# next hourly run then sees the slot is done.
push_head() {
    local i
    for i in 1 2 3; do
        timeout 300 git push --quiet origin "HEAD:$BRANCH" >> "$LOG" 2>&1 && return 0
        sleep $((i * 20))
        timeout 120 git fetch --quiet origin "$BRANCH" >> "$LOG" 2>&1 || continue
        git rebase --quiet "origin/$BRANCH" >> "$LOG" 2>&1 || { git rebase --abort 2>/dev/null || true; return 1; }
    done
    return 1
}
export GIT_AUTHOR_NAME="EDH collector" GIT_AUTHOR_EMAIL="action@github.com"
export GIT_COMMITTER_NAME="$GIT_AUTHOR_NAME" GIT_COMMITTER_EMAIL="$GIT_AUTHOR_EMAIL"

# The learning record goes out BEFORE the drift gate can stop the run (#43), and
# a failure to push it must not cost the publish.
if [ "$PUBLISH" = 1 ] && [ -f data/_shape_observations.jsonl ]; then
    git add -f data/_shape_observations.jsonl
    if ! git diff --cached --quiet; then
        git commit --quiet -m "Record shape observation"
        # One plain push: the collected files are still uncommitted, so this is no
        # place to rebase. If it is refused, the commit goes out with the data.
        timeout 300 git push --quiet origin "HEAD:$BRANCH" >> "$LOG" 2>&1 \
            || say "could not push the shape observation yet"
    fi
fi

# Compare with the published baseline, which is why this runs before the commit.
RC=0
"$PY" scripts/detect_schema_drift.py --previous-ref HEAD >> "$LOG" 2>&1 || RC=$?
[ "$RC" = 0 ] || die "slot $SLOT: the schema-drift gate blocked the publish"
"$PY" scripts/report_span_shortfall.py >> "$LOG" 2>&1 || true
field_drift="$(out field_drift)"; shortfalls="$(out shortfalls)"
notes=""
[ -z "$field_drift" ] || notes="$notes [NOTE: field drift]"
[ -z "$shortfalls" ] || [ "$shortfalls" = 0 ] || notes="$notes [NOTE: $shortfalls span shortfalls]"
points="$(jq -r 'first((.dataset_reports // [])[] | select(.dataset_name == "entsoe") | .data_points) // 0' data/data_quality_report.json)"

if [ "$PUBLISH" = 0 ]; then
    done_ok "no-publish test passed: slot $SLOT, entsoe $points points, overall $overall$notes"
fi

# ---- publish ---------------------------------------------------------------
mkdir -p docs
for f in $FEEDS; do [ ! -f "data/$f.json" ] || cp "data/$f.json" docs/; done
git add -f data/*.json docs/*.json
git diff --cached --quiet && die "slot $SLOT: the collection changed nothing"
# Augur's gate greps for '^Update energy data': keep the subject's first words.
git commit --quiet -m "Update energy data$notes" -m "Slot $SLOT, collected on sadalsuud.${field_drift:+ Field drift: $field_drift}"
push_head || die "slot $SLOT: could not push the data"

if [ -n "${NETLIFY_BUILD_HOOK:-}" ]; then
    # URL on stdin: it is a secret, and argv is world-readable.
    printf 'url = "%s"\n' "$NETLIFY_BUILD_HOOK" | curl -fsS -m 30 -o /dev/null -X POST -d '{}' -K - >> "$LOG" 2>&1 \
        || say "the dashboard rebuild hook failed"
fi
done_ok "published slot $SLOT: entsoe $points points, overall $overall$notes"
