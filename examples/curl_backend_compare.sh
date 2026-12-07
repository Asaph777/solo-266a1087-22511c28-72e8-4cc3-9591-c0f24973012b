#!/usr/bin/env bash
# API examples that compare the two storage backends of the tile drill.
#
# Topology after `docker compose up --build`:
#   HTTP backend drill  : http://127.0.0.1:8000  (engine -> storage-sim:8001)
#   In-process drill    : http://127.0.0.1:8002  (StorageLayerSim inside)
#   storage-sim direct  : http://127.0.0.1:8020
#
# Usage:
#   bash examples/curl_backend_compare.sh
#   HTTP_URL=http://127.0.0.1:8000 INPROC_URL=http://127.0.0.1:8002 \
#     STORAGE_URL=http://127.0.0.1:8020 bash examples/curl_backend_compare.sh
#
# The script prints the key JSON responses with small stdlib formatters
# (Python 3.11 compatible); the automated cross-backend assertions live in
# examples/compare_backends.py (python3 examples/compare_backends.py).
set -u

HTTP_URL="${HTTP_URL:-http://127.0.0.1:8000}"
INPROC_URL="${INPROC_URL:-http://127.0.0.1:8002}"
STORAGE_URL="${STORAGE_URL:-http://127.0.0.1:8020}"
PY="${PYTHON:-python3}"

pp() {
  if command -v "$PY" >/dev/null 2>&1; then "$PY" -m json.tool; else cat; fi
}

# Reusable stdlib formatter: read a batch report on stdin and print the
# per-position storage dispatch delay/outcome coordinates.
format_replay() {
  "$PY" -c '
import json, sys
r = json.load(sys.stdin)
print("batch", r["batch_id"], "ok", r["ok"], "failed", r["failed"], "echoed seed", r["config"]["seed"])
for pos, t in enumerate(r["results"]):
    tid = t["tile_id"]
    rows = [(e["attempt"], e.get("delay_ms"), e.get("outcome"))
            for e in t["events"]
            if e["phase"] == "storage" and e["kind"] == "dispatch"]
    print("  pos=%d %-16s storage_dispatch=%s" % (pos, tid, rows))
'
}

format_tile() {
  "$PY" -c '
import json, sys
t = json.load(sys.stdin)["results"][0]
print("  -> status=%s reason=%s layer=%s q=%s s=%s charged=%s" % (
    t["status"], t["reason"], t["failed_layer"],
    t["query_attempts"], t["storage_attempts"], t["quota_charged"]))
'
}

echo "== health: both drill backends + storage direct =="
echo "-- HTTP-backend drill ($HTTP_URL)";        curl -sS "$HTTP_URL/healthz" | pp
echo "-- in-process drill ($INPROC_URL)";       curl -sS "$INPROC_URL/healthz" | pp
echo "-- storage-sim direct ($STORAGE_URL)";    curl -sS "$STORAGE_URL/healthz" | pp
echo

# Same fixed-seed jitter batch against BOTH backends.  The storage dispatch
# events now carry delay_ms/outcome keyed by tile position + attempt, and the
# two responses must show the same per-position delays.
SEED=20261207
REPLAY_BODY=$(cat <<JSON
{
  "tiles": ["compare/tile-0","compare/tile-1","compare/tile-2","compare/tile-3",
            "compare/tile-4","compare/tile-5","compare/tile-6","compare/tile-7"],
  "seed": $SEED,
  "concurrency": 8,
  "storage_concurrency": 8,
  "query_timeout_ms": 2000,
  "storage_timeout_ms": 3000,
  "deadline_ms": 15000,
  "retry_quota": 0,
  "storage_fault": {"delay_ms": 15, "jitter_ms": 60}
}
JSON
)

echo "== seeded replay on HTTP backend (seed=$SEED) =="
curl -sS -X POST "$HTTP_URL/api/drill/batch" -H 'Content-Type: application/json' \
  --data "$REPLAY_BODY" | format_replay
echo

echo "== seeded replay on IN-PROCESS backend (same seed/inputs) =="
curl -sS -X POST "$INPROC_URL/api/drill/batch" -H 'Content-Type: application/json' \
  --data "$REPLAY_BODY" | format_replay
echo

echo "== headline typing fix: permanent script fault returns HTTP 503 =="
TYPING_BODY='{
  "tiles": ["curl-perm-503"], "seed": 20261210,
  "retry_quota": 3, "storage_concurrency": 1,
  "storage_timeout_ms": 1000, "deadline_ms": 5000,
  "storage_fault": {"delay_ms": 2, "fail_times": 1, "fail_kind": "permanent"}
}'
for base in "$HTTP_URL" "$INPROC_URL"; do
  echo "-- POST $base/api/drill/batch"
  curl -sS -X POST "$base/api/drill/batch" -H 'Content-Type: application/json' \
    --data "$TYPING_BODY" | format_tile
done
echo "  expected on BOTH: failed / storage_permanent_error / s=1 / charged=0 (no retry)"
echo

echo "== mismatch the other way: transient script fault disguised as HTTP 404 =="
TRANS_BODY='{
  "tiles": ["curl-trans-404"], "seed": 20261211,
  "retry_quota": 1, "storage_concurrency": 1,
  "storage_timeout_ms": 1000, "deadline_ms": 5000,
  "storage_fault": {"sequence": [
    {"outcome": "transient", "status": 404, "message": "temporary but 404"},
    {"outcome": "ok", "delay_ms": 2}
  ]}
}'
for base in "$HTTP_URL" "$INPROC_URL"; do
  echo "-- POST $base/api/drill/batch"
  curl -sS -X POST "$base/api/drill/batch" -H 'Content-Type: application/json' \
    --data "$TRANS_BODY" | format_tile
done
echo "  expected on BOTH: ok / s=2 / charged=1 (script type drives retry)"
echo

echo "== storage direct API: original-format sequence via POST body =="
curl -sS -X POST "$STORAGE_URL/tiles/curl/direct-perm" -H 'Content-Type: application/json' \
  --data '{
    "sequence": [{"outcome": "permanent", "status": 503, "message": "curl direct"}],
    "seed": 20261212, "tile_position": 0, "attempt_index": 0,
    "batch_id": "curl-direct-perm-2"
  }' -D - -o /tmp/curl-direct-perm.json | grep -iE '^HTTP|x-fault-outcome|x-fault-delay' || true
echo "  response body:"
"$PY" -m json.tool /tmp/curl-direct-perm.json 2>/dev/null | head -20 || cat /tmp/curl-direct-perm.json
echo

echo "== storage executed-attempt log (adopted script delay + type) =="
curl -sS "$STORAGE_URL/control/attempts?batch_id=curl-direct-perm-2" | pp
echo

echo "== storage control metrics (recent attempts included) =="
curl -sS "$STORAGE_URL/control/metrics" | "$PY" -c '
import json, sys
m = json.load(sys.stdin)
print("requests_total=", m["requests_total"], "attempts_recorded=", m["attempts_recorded"])
for a in m["recent_attempts"][-5:]:
    print("  seq", a["seq"], "pos", a["tile_position"], "att", a["attempt_index"],
          "outcome", a["script_outcome"], "delay_ms", a["delay_ms"], "http", a["http_status"])
'
echo
echo "Done. For enforced cross-backend assertions run:"
echo "  python3 examples/compare_backends.py \\"
echo "    --http-url \"$HTTP_URL\" --inproc-url \"$INPROC_URL\" --storage-url \"$STORAGE_URL\""
