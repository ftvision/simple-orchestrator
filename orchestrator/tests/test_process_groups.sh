#!/usr/bin/env bash
# Tests: stop/pause/unpause signal the whole process group, not just the
# direct child PID.  Requires start_new_session=True + killpg fixes.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_process_groups ==="
trap stop_daemon EXIT
start_daemon

# -------------------------------------------------------------------------
# stop kills grandchildren
#
# The container runs a Python script that forks a grandchild (sleep 9999)
# and prints its PID as the first log line.  Before the fix, `stop` only
# sent SIGTERM to the direct child PID; sleep 9999 was left as an orphan.
# -------------------------------------------------------------------------
$ORCHESTRATE run --name t-pgrp -- python3 -c "
import subprocess, time, sys
child = subprocess.Popen(['sleep', '9999'])
print(child.pid, flush=True)
time.sleep(9999)
" > /dev/null

sleep 0.5   # let the grandchild start and log its PID

GRANDCHILD=$($ORCHESTRATE logs t-pgrp | head -1 | tr -d '[:space:]')

if [[ -z "$GRANDCHILD" || ! "$GRANDCHILD" =~ ^[0-9]+$ ]]; then
    fail "grandchild PID not in logs (got: '$GRANDCHILD')"
    summarize; exit 1
fi
ok "grandchild PID captured: $GRANDCHILD"

kill -0 "$GRANDCHILD" 2>/dev/null \
    && ok  "grandchild alive before stop" \
    || fail "grandchild already dead before stop"

$ORCHESTRATE stop t-pgrp

kill -0 "$GRANDCHILD" 2>/dev/null \
    && fail "grandchild still alive after stop (killpg not working)" \
    || ok   "grandchild killed by stop (killpg works)"

$ORCHESTRATE rm t-pgrp

# -------------------------------------------------------------------------
# pause/unpause propagate to grandchildren
#
# A tick-counting grandchild prints a line every 0.2 s.  After pause, the
# count must not grow; after unpause it must resume.  This only works if
# SIGSTOP/SIGCONT reach the whole process group.
# -------------------------------------------------------------------------
$ORCHESTRATE run --name t-pgrp2 -- python3 -c "
import subprocess, time
# Grandchild ticks independently of the parent Python process.
subprocess.Popen(['bash', '-c', 'while true; do echo tick; sleep 0.2; done'])
time.sleep(9999)
" > /dev/null

sleep 0.8

$ORCHESTRATE pause t-pgrp2
COUNT_BEFORE=$($ORCHESTRATE logs t-pgrp2 | wc -l | tr -d ' ')
sleep 1.0
COUNT_PAUSED=$($ORCHESTRATE logs t-pgrp2 | wc -l | tr -d ' ')
assert_eq "grandchild frozen by pause" "$COUNT_BEFORE" "$COUNT_PAUSED"

$ORCHESTRATE unpause t-pgrp2
sleep 0.8
COUNT_AFTER=$($ORCHESTRATE logs t-pgrp2 | wc -l | tr -d ' ')
assert_gt "grandchild resumes after unpause" "$COUNT_AFTER" "$COUNT_PAUSED"

$ORCHESTRATE stop t-pgrp2 && $ORCHESTRATE rm t-pgrp2

summarize
