#!/usr/bin/env bash
# Tests: create/start/stop/rm, ps, inspect, restart after exit.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_lifecycle ==="
trap stop_daemon EXIT
start_daemon

# --- run returns a 12-char ID ---
ID=$($ORCHESTRATE run --name t-life -- bash -c 'echo hello; sleep 0.3; echo bye')
[[ ${#ID} -eq 12 ]] && ok "run returns 12-char id" || fail "run id length: '${ID}'"

# --- ps shows the container while running ---
PS_OUT=$($ORCHESTRATE ps)
assert_contains "ps shows name"         "$PS_OUT" "t-life"
assert_contains "ps shows running state" "$PS_OUT" "running"

# --- inspect reflects correct state ---
assert_eq "inspect state=running" "$(inspect_field t-life state)" "running"

# --- container exits naturally ---
wait_for_state t-life exited 10 && ok "transitions to exited" || fail "timed out waiting for exited"

assert_eq "inspect state=exited" "$(inspect_field t-life state)" "exited"

EXIT_CODE=$(inspect_field t-life exit_code)
assert_eq "exit_code is 0" "$EXIT_CODE" "0"

# --- default ps hides exited containers ---
assert_not_contains "ps hides exited by default" "$($ORCHESTRATE ps)"   "t-life"
assert_contains     "ps -a shows exited"          "$($ORCHESTRATE ps -a)" "t-life"

# --- logs contain the output ---
LOGS=$($ORCHESTRATE logs t-life)
assert_contains "logs: first line" "$LOGS" "hello"
assert_contains "logs: last line"  "$LOGS" "bye"

# --- restart an exited container ---
$ORCHESTRATE start t-life
assert_eq "restart: state=running" "$(inspect_field t-life state)" "running"

# --- stop ---
$ORCHESTRATE stop t-life
assert_eq "stop: state=exited" "$(inspect_field t-life state)" "exited"

# --- rm ---
$ORCHESTRATE rm t-life
assert_not_contains "rm removes from registry" "$($ORCHESTRATE ps -a)" "t-life"

summarize
