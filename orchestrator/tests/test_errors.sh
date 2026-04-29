#!/usr/bin/env bash
# Tests: 404 not-found and 409 conflict error paths.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_errors ==="
trap stop_daemon EXIT
start_daemon

# --- 404: unknown container ---
OUT=$($ORCHESTRATE inspect  nonexistent 2>&1 || true); assert_contains "inspect nonexistent"  "$OUT" "not found"
OUT=$($ORCHESTRATE start    nonexistent 2>&1 || true); assert_contains "start nonexistent"    "$OUT" "not found"
OUT=$($ORCHESTRATE stop     nonexistent 2>&1 || true); assert_contains "stop nonexistent"     "$OUT" "not found"
OUT=$($ORCHESTRATE rm       nonexistent 2>&1 || true); assert_contains "rm nonexistent"       "$OUT" "not found"
OUT=$($ORCHESTRATE logs     nonexistent 2>&1 || true); assert_contains "logs nonexistent"     "$OUT" "not found"

# --- 409: duplicate name ---
$ORCHESTRATE run --name t-dup -- sleep 60 > /dev/null
OUT=$($ORCHESTRATE run --name t-dup -- sleep 60 2>&1 || true)
assert_contains "duplicate name rejected" "$OUT" "already in use"

# --- 409: lifecycle state guards ---
OUT=$($ORCHESTRATE start t-dup 2>&1 || true);   assert_contains "start running → error"  "$OUT" "cannot start"
OUT=$($ORCHESTRATE rm    t-dup 2>&1 || true);   assert_contains "rm running → error"     "$OUT" "stop"
OUT=$($ORCHESTRATE unpause t-dup 2>&1 || true); assert_contains "unpause running → error" "$OUT" "cannot unpause"

$ORCHESTRATE pause t-dup
OUT=$($ORCHESTRATE pause t-dup 2>&1 || true);   assert_contains "pause paused → error"  "$OUT" "cannot pause"
$ORCHESTRATE stop t-dup && $ORCHESTRATE rm t-dup

# --- 409: stop/start on exited container ---
$ORCHESTRATE run --name t-done -- echo hi > /dev/null
wait_for_state t-done exited 5 || { fail "t-done did not exit"; summarize; exit 1; }

OUT=$($ORCHESTRATE stop t-done 2>&1 || true);   assert_contains "stop exited → error"   "$OUT" "not stoppable"
$ORCHESTRATE rm t-done

summarize
