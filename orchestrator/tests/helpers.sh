#!/usr/bin/env bash
# tests/helpers.sh — sourced by every test script in orchestrator/tests/.
#
# Uses a separate socket and shim base so tests can run alongside the
# stdlib version without interference.

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
ROOT_DIR="$(cd "$SCRIPT_DIR/.." && pwd)"

export ORCHESTRATOR_SOCKET="${ORCHESTRATOR_SOCKET:-/tmp/orchestrator-async.sock}"
export ORCHESTRATOR_SHIM_BASE="${ORCHESTRATOR_SHIM_BASE:-/tmp/orchestrator-shims-test}"
export PYTHONPATH="$ROOT_DIR"

ORCHESTRATE="python3 $ROOT_DIR/orchestrate.py"
ORCHESTRATED="python3 -m orchestratord"

DAEMON_PID=""
PASS=0
FAIL=0

# ---------------------------------------------------------------------------
# Daemon management
# ---------------------------------------------------------------------------

start_daemon() {
    # Kill any stale daemon holding the socket, then start a fresh one.
    pkill -f "orchestratord.*$ORCHESTRATOR_SOCKET" 2>/dev/null || true
    sleep 0.1
    rm -f "$ORCHESTRATOR_SOCKET"
    $ORCHESTRATED --socket "$ORCHESTRATOR_SOCKET" 2>/dev/null &
    DAEMON_PID=$!
    local attempts=30
    while ! $ORCHESTRATE ping &>/dev/null; do
        sleep 0.1
        attempts=$((attempts - 1))
        [[ $attempts -gt 0 ]] || { echo "FATAL: daemon did not start"; exit 1; }
    done
}

stop_daemon() {
    [[ -n "$DAEMON_PID" ]] && kill "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
    DAEMON_PID=""
}

crash_daemon() {
    # SIGKILL — simulates an unclean crash for recovery tests.
    [[ -n "$DAEMON_PID" ]] && kill -9 "$DAEMON_PID" 2>/dev/null || true
    wait "$DAEMON_PID" 2>/dev/null || true
    DAEMON_PID=""
}

restart_daemon() {
    stop_daemon
    start_daemon
}

# ---------------------------------------------------------------------------
# Assertions
# ---------------------------------------------------------------------------

ok()   { echo "  OK  $*"; PASS=$((PASS + 1)); }
fail() { echo " FAIL $*"; FAIL=$((FAIL + 1)); }

assert_eq() {
    local desc="$1" got="$2" want="$3"
    [[ "$got" == "$want" ]] && ok "$desc" || fail "$desc — got '$got', want '$want'"
}

assert_ne() {
    local desc="$1" got="$2" not_want="$3"
    [[ "$got" != "$not_want" ]] && ok "$desc" || fail "$desc — unexpectedly got '$got'"
}

assert_contains() {
    local desc="$1" haystack="$2" needle="$3"
    [[ "$haystack" == *"$needle"* ]] && ok "$desc" || fail "$desc — missing '$needle'"
}

assert_not_contains() {
    local desc="$1" haystack="$2" needle="$3"
    [[ "$haystack" != *"$needle"* ]] && ok "$desc" || fail "$desc — unexpectedly found '$needle'"
}

assert_gt() {
    local desc="$1" a="$2" b="$3"
    [[ "$a" -gt "$b" ]] && ok "$desc" || fail "$desc — $a not > $b"
}

# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------

wait_for_state() {
    local id="$1" want="$2" timeout="${3:-5}"
    local deadline=$((SECONDS + timeout))
    while [[ $SECONDS -lt $deadline ]]; do
        local got
        got=$($ORCHESTRATE inspect "$id" 2>/dev/null \
              | python3 -c "import sys,json; print(json.load(sys.stdin)['state'])" 2>/dev/null) || true
        [[ "$got" == "$want" ]] && return 0
        sleep 0.1
    done
    return 1
}

inspect_field() {
    $ORCHESTRATE inspect "$1" \
      | python3 -c "import sys,json; print(json.load(sys.stdin).get('$2', ''))"
}

summarize() {
    echo ""
    echo "Results: $PASS passed, $FAIL failed"
    [[ $FAIL -eq 0 ]]
}
