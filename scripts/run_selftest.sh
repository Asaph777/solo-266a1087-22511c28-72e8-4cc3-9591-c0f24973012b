#!/usr/bin/env bash
# Run the offline pytest self-test suite (shared quota, late responses,
# slot capacity, deadline guards, API, HTTP storage wiring, seed replay,
# fault typing, shipped scenarios).
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
"$PY" -m pytest tests -v "$@"
