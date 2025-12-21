#!/bin/sh
# Runs every failure test against a real cluster. Extra options go to pytest:
#   ./run_failure_tests.sh --rounds 45
#   ./run_failure_tests.sh --backend compose    (in containers, not local processes)
set -e
cd "$(dirname "$0")"
exec .venv/bin/pytest -v tests/test_sync.py tests/test_failures.py "$@"
