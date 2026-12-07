#!/usr/bin/env bash
# Run the offline pytest self-test suite (shared quota, late responses,
# slot capacity, deadline guards, API, HTTP storage wiring, shipped scenarios).
set -euo pipefail
cd "$(dirname "$0")/.."
python3 -m pytest tests -v "$@"
