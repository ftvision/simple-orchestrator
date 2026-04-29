#!/usr/bin/env bash
# Tests: CREATED and RUNNING containers survive a daemon crash.
#
# The shim process keeps the container alive and persists state to disk, so
# a restarted daemon can reconstruct containers without disrupting them.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_recovery ==="
trap stop_daemon EXIT
start_daemon

# --- CREATED container (never started) ---
$ORCHESTRATE create --name t-created -- echo hello > /dev/null
assert_eq "pre-crash: created state" "$(inspect_field t-created state)" "created"

# --- RUNNING container ---
ID=$($ORCHESTRATE run --name t-running -- bash -c 'while true; do echo tick; sleep 0.2; done')
sleep 0.6   # collect a few lines before crashing

LINES_BEFORE=$($ORCHESTRATE logs t-running | wc -l | tr -d ' ')
assert_gt "pre-crash: has output" "$LINES_BEFORE" "0"

# --- Crash the daemon with SIGKILL (simulates OOM / hard kill) ---
crash_daemon
sleep 0.4   # shim keeps container running, accumulates more output

# --- Restart daemon ---
rm -f "$ORCHESTRATOR_SOCKET"
$ORCHESTRATED --socket "$ORCHESTRATOR_SOCKET" 2>/dev/null &
DAEMON_PID=$!
attempts=30
while ! $ORCHESTRATE ping &>/dev/null; do
    sleep 0.1
    attempts=$((attempts - 1))
    [[ $attempts -gt 0 ]] || { echo "FATAL: daemon did not restart"; exit 1; }
done

# --- CREATED container recovered ---
assert_eq "post-crash: created still present" "$(inspect_field t-created state)" "created"

# --- RUNNING container recovered and still alive ---
assert_eq "post-crash: running still running" "$(inspect_field t-running state)" "running"

# --- Container produced output while daemon was down ---
sleep 0.4   # let tail_log pick up lines written during the crash window
LINES_AFTER=$($ORCHESTRATE logs t-running | wc -l | tr -d ' ')
assert_gt "post-crash: output accumulated during crash" "$LINES_AFTER" "$LINES_BEFORE"

# --- Clean up ---
$ORCHESTRATE stop  t-running && $ORCHESTRATE rm t-running
$ORCHESTRATE rm    t-created

summarize
