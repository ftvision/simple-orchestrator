#!/usr/bin/env bash
# Tests: SIGSTOP freezes output, SIGCONT resumes it, state transitions correct.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_pause_unpause ==="
trap stop_daemon EXIT
start_daemon

ID=$($ORCHESTRATE run --name t-pause -- bash -c 'while true; do echo tick; sleep 0.2; done')
sleep 0.8   # collect at least a few lines

COUNT_BEFORE=$($ORCHESTRATE logs t-pause | wc -l | tr -d ' ')

$ORCHESTRATE pause t-pause
assert_eq "pause: state=paused" "$(inspect_field t-pause state)" "paused"

sleep 1.0   # frozen — output must not grow

COUNT_PAUSED=$($ORCHESTRATE logs t-pause | wc -l | tr -d ' ')
assert_eq "log count frozen while paused" "$COUNT_BEFORE" "$COUNT_PAUSED"

$ORCHESTRATE unpause t-pause
assert_eq "unpause: state=running" "$(inspect_field t-pause state)" "running"

sleep 0.8   # let it produce more output

COUNT_AFTER=$($ORCHESTRATE logs t-pause | wc -l | tr -d ' ')
assert_gt "log count grows after unpause" "$COUNT_AFTER" "$COUNT_PAUSED"

$ORCHESTRATE stop t-pause && $ORCHESTRATE rm t-pause

summarize
