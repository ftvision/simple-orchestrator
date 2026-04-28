#!/usr/bin/env bash
# Tests: ring-buffer cap at 1000 lines, follow mode streams and terminates.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_logs ==="
TMPFILE=$(mktemp)
trap 'rm -f "$TMPFILE"; stop_daemon' EXIT
start_daemon

# ---------------------------------------------------------------------------
# Ring buffer: seq 1 2000 produces 2000 lines; only the last 1000 are kept.
# ---------------------------------------------------------------------------
$ORCHESTRATE run --name t-flood -- bash -c 'seq 1 2000' > /dev/null
wait_for_state t-flood exited 10 || { fail "t-flood did not exit in time"; summarize; exit 1; }

LOG_LINES=$(inspect_field t-flood log_lines)
assert_eq "ring buffer capped at 1000" "$LOG_LINES" "1000"

FIRST=$($ORCHESTRATE logs t-flood | head -1 | tr -d '[:space:]')
LAST=$($ORCHESTRATE logs t-flood  | tail -1 | tr -d '[:space:]')
assert_eq "oldest 1000 lines evicted (first retained = 1001)" "$FIRST" "1001"
assert_eq "newest lines kept (last = 2000)"                   "$LAST"  "2000"

$ORCHESTRATE rm t-flood

# ---------------------------------------------------------------------------
# Follow mode: streams all lines and exits when the process finishes.
# ---------------------------------------------------------------------------
$ORCHESTRATE run --name t-follow -- bash -c \
    'for i in $(seq 1 5); do echo "L$i"; sleep 0.1; done' > /dev/null

# timeout 10: if the terminal chunk is never sent, the test will not hang forever.
timeout 10 $ORCHESTRATE logs -f t-follow > "$TMPFILE" || true

LINE_COUNT=$(wc -l < "$TMPFILE" | tr -d ' ')
assert_eq "follow receives all 5 lines" "$LINE_COUNT" "5"
assert_contains "follow: first line present" "$(cat "$TMPFILE")" "L1"
assert_contains "follow: last line present"  "$(cat "$TMPFILE")" "L5"

$ORCHESTRATE rm t-follow

summarize
