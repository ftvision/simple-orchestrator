#!/usr/bin/env bash
# Tests: exec stdin-EOF fix (no hang), exec cwd inheritance.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_exec ==="
trap stop_daemon EXIT
start_daemon

ID=$($ORCHESTRATE run --name t-exec -- sleep 60)

# -------------------------------------------------------------------------
# stdin EOF fix: before the fix, piping input to `exec cat` hung forever
# because the client never sent SHUT_WR, so the server never closed
# proc.stdin, so cat waited forever for more input.
# -------------------------------------------------------------------------

OUTPUT=$(echo "hello world" | timeout 5 $ORCHESTRATE exec "$ID" -- cat 2>&1 \
         || echo "TIMEOUT_OR_ERROR")
assert_eq "exec cat with piped stdin" "$OUTPUT" "hello world"

OUTPUT=$(printf "alpha\nbeta\ngamma\n" \
         | timeout 5 $ORCHESTRATE exec "$ID" -- wc -l 2>&1 \
         | tr -d ' ' \
         || echo "FAIL")
assert_eq "exec wc -l counts piped lines" "$OUTPUT" "3"

# exec a command that produces output without reading stdin
OUTPUT=$(echo "" | timeout 5 $ORCHESTRATE exec "$ID" -- echo "ping" 2>&1 || echo "FAIL")
assert_eq "exec echo with no stdin" "$OUTPUT" "ping"

# -------------------------------------------------------------------------
# cwd inheritance: exec pwd must match the cwd captured at container launch.
# -------------------------------------------------------------------------
CONTAINER_CWD=$(inspect_field "$ID" cwd)
assert_ne "cwd field is set" "$CONTAINER_CWD" ""

EXEC_PWD=$(echo "" | timeout 5 $ORCHESTRATE exec "$ID" -- pwd 2>&1 \
           | tr -d '[:space:]' \
           || echo "FAIL")
assert_eq "exec pwd matches container cwd" "$EXEC_PWD" "$CONTAINER_CWD"

$ORCHESTRATE stop t-exec && $ORCHESTRATE rm t-exec

summarize
