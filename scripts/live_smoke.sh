#!/usr/bin/env bash
# Real-process end-to-end smoke for both deployment wirings:
#   A) one uvicorn process with in-process two-layer simulation (default)
#   B) drill uvicorn + standalone storage-sim uvicorn over HTTP (compose wiring)
# Runs examples/drill_demo.py against each and fails on any embedded check.
set -euo pipefail
cd "$(dirname "$0")/.."
PY="${PYTHON:-python3}"
LOGDIR="${LOGDIR:-/tmp/tile-drill-smoke}"
mkdir -p "$LOGDIR"

P1=8100   # drill, in-process storage
P2=8101   # standalone storage-sim
P3=8102   # drill, HTTP storage backend

PIDS=""
cleanup() {
  for pid in $PIDS; do kill "$pid" 2>/dev/null || true; done
}
trap cleanup EXIT

wait_health() {
  local url="$1" i
  for i in $(seq 1 80); do
    if "$PY" -c "import urllib.request,sys; r=urllib.request.urlopen('$url',timeout=2); sys.exit(0 if r.status==200 else 1)" 2>/dev/null; then
      return 0
    fi
    sleep 0.5
  done
  echo "health wait failed: $url" >&2
  return 1
}

echo "=========================================================="
echo "Topology A: single FastAPI process (in-process layers)"
echo "=========================================================="
"$PY" -m uvicorn app.drill.main:app --host 127.0.0.1 --port "$P1" \
  > "$LOGDIR/drill-inproc.log" 2>&1 &
PIDS="$!"
wait_health "http://127.0.0.1:$P1/healthz"
"$PY" examples/drill_demo.py --base-url "http://127.0.0.1:$P1"

echo
echo "=========================================================="
echo "Topology B: drill -> storage-sim over HTTP (compose-like)"
echo "=========================================================="
"$PY" -m uvicorn app.storage_service.main:app --host 127.0.0.1 --port "$P2" \
  > "$LOGDIR/storage.log" 2>&1 &
PIDS="$PIDS $!"
wait_health "http://127.0.0.1:$P2/healthz"

STORAGE_BACKEND=http STORAGE_URL="http://127.0.0.1:$P2" \
  "$PY" -m uvicorn app.drill.main:app --host 127.0.0.1 --port "$P3" \
  > "$LOGDIR/drill-http.log" 2>&1 &
PIDS="$PIDS $!"
wait_health "http://127.0.0.1:$P3/healthz"
"$PY" -c "import urllib.request,json; print('health:', json.load(urllib.request.urlopen('http://127.0.0.1:$P3/healthz')))"
"$PY" examples/drill_demo.py --base-url "http://127.0.0.1:$P3"

echo
echo "=========================================================="
echo "Cross-backend comparison: same seeded replay + fault typing"
echo "  HTTP drill : $P3 (-> storage-sim $P2)"
echo "  Inproc drill: $P1"
echo "=========================================================="
"$PY" examples/compare_backends.py \
  --http-url "http://127.0.0.1:$P3" \
  --inproc-url "http://127.0.0.1:$P1" \
  --storage-url "http://127.0.0.1:$P2"

echo
echo "=========================================================="
echo "curl comparison examples (both backends + storage direct)"
echo "=========================================================="
HTTP_URL="http://127.0.0.1:$P3" INPROC_URL="http://127.0.0.1:$P1" \
STORAGE_URL="http://127.0.0.1:$P2" PYTHON="$PY" \
  bash examples/curl_backend_compare.sh > "$LOGDIR/curl-backend-compare.log" 2>&1
echo "curl backend compare output -> $LOGDIR/curl-backend-compare.log"
tail -n 5 "$LOGDIR/curl-backend-compare.log"

echo
echo "ALL LIVE SMOKE CHECKS PASSED"
