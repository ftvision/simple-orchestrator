#!/usr/bin/env bash
# Run every test_*.sh in this directory and report an aggregate result.
set -uo pipefail
SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

PASS_SUITES=0
FAIL_SUITES=0
FAILED_NAMES=()

for script in "$SCRIPT_DIR"/test_*.sh; do
    name=$(basename "$script")
    echo ""
    echo "----------------------------------------------------------------------"
    if bash "$script"; then
        PASS_SUITES=$((PASS_SUITES + 1))
    else
        FAIL_SUITES=$((FAIL_SUITES + 1))
        FAILED_NAMES+=("$name")
    fi
done

echo ""
echo "======================================================================"
echo "Suites: $PASS_SUITES passed, $FAIL_SUITES failed"

if [[ $FAIL_SUITES -gt 0 ]]; then
    echo "Failed: ${FAILED_NAMES[*]}"
    exit 1
fi

echo "All suites passed."
