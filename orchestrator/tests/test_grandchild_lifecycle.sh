#!/usr/bin/env bash
# Tests: grandchildren that escape the container's process group are cleaned up
# when the container exits.
#
# The container forks a `sleep 9999` and moves it to its own process group
# (os.setpgid), so killpg on the container's PGID can't reach it.  Without
# PR_SET_CHILD_SUBREAPER on the shim, the sleep orphans to init and leaks.
# With it, the sleep re-parents to the shim, which kills and reaps it.
set -uo pipefail
source "$(dirname "$0")/helpers.sh"

echo "=== test_grandchild_lifecycle ==="
trap stop_daemon EXIT
start_daemon

ID=$($ORCHESTRATE run --name t-gc -- python3 -c "
import subprocess, os, sys
child = subprocess.Popen(['sleep', '9999'], preexec_fn=os.setpgrp)
print(child.pid, flush=True)
sys.exit(0)                         # container exits immediately
")

wait_for_state "$ID" exited 5 || { fail "container did not reach exited state"; summarize; exit 1; }

GRANDCHILD=$($ORCHESTRATE logs "$ID" | head -1 | tr -d '[:space:]')
if [[ -z "$GRANDCHILD" || ! "$GRANDCHILD" =~ ^[0-9]+$ ]]; then
    fail "grandchild PID not in logs (got: '$GRANDCHILD')"
    summarize; exit 1
fi
ok "grandchild PID captured: $GRANDCHILD"

sleep 0.3   # give shim time to finish cleanup

kill -0 "$GRANDCHILD" 2>/dev/null \
    && fail "grandchild leaked after container exited (still running)" \
    || ok   "grandchild cleaned up when container exited"

$ORCHESTRATE rm "$ID"

summarize
