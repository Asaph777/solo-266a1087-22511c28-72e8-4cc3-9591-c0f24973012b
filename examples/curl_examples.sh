#!/usr/bin/env bash
# Callable curl examples for the tile retry fault-drill platform.
# Usage:  BASE_URL=http://127.0.0.1:8000 bash examples/curl_examples.sh
# Requires curl; python3 is used only to pretty-print JSON when available.
set -u

BASE_URL="${BASE_URL:-http://127.0.0.1:8000}"
PY="${PYTHON:-python3}"

pp() {
  if command -v "$PY" >/dev/null 2>&1; then "$PY" -m json.tool; else cat; fi
}

echo "== health =="
curl -sS --fail "$BASE_URL/healthz" | pp
echo

echo "== 1) healthy batch (6 tiles) =="
curl -sS -X POST "$BASE_URL/api/drill/batch" \
  -H 'Content-Type: application/json' \
  --data @- <<'JSON' | pp
{
  "tiles": ["10/843/408", "10/843/409", "10/844/408",
            "11/1618/822", "11/1619/822", "12/3237/1645"],
  "concurrency": 6,
  "storage_concurrency": 4,
  "query_timeout_ms": 1500,
  "storage_timeout_ms": 1200,
  "deadline_ms": 8000,
  "retry_quota": 3,
  "slot_full_policy": "wait",
  "slot_wait_ms": 2000,
  "storage_fault": {"delay_ms": 20}
}
JSON
echo

echo "== 2) shared quota = 2: query + storage each fail once then recover =="
curl -sS -X POST "$BASE_URL/api/drill/batch" \
  -H 'Content-Type: application/json' \
  --data @- <<'JSON' | pp
{
  "tiles": ["shared-split"],
  "retry_quota": 2,
  "query_timeout_ms": 1000,
  "storage_timeout_ms": 1000,
  "deadline_ms": 8000,
  "query_fault":   {"delay_ms": 10, "fail_times": 1, "fail_kind": "transient"},
  "storage_fault": {"delay_ms": 10, "fail_times": 1, "fail_kind": "transient"}
}
JSON
echo

echo "== 3) shared quota = 1: query retry spends the only token; storage cannot retry =="
curl -sS -X POST "$BASE_URL/api/drill/batch" \
  -H 'Content-Type: application/json' \
  --data @- <<'JSON' | pp
{
  "tiles": ["shared-starved"],
  "retry_quota": 1,
  "query_timeout_ms": 1000,
  "storage_timeout_ms": 1000,
  "deadline_ms": 8000,
  "query_fault":   {"delay_ms": 10, "fail_times": 1},
  "storage_fault": {"delay_ms": 10, "fail_times": 1}
}
JSON
echo

echo "== 4) late storage response: 600ms delay vs 120ms storage timeout =="
curl -sS -X POST "$BASE_URL/api/drill/batch" \
  -H 'Content-Type: application/json' \
  --data @- <<'JSON' | pp
{
  "tiles": ["late-storage"],
  "storage_concurrency": 1,
  "query_timeout_ms": 500,
  "storage_timeout_ms": 120,
  "deadline_ms": 3000,
  "retry_quota": 0,
  "slot_full_policy": "wait",
  "slot_wait_ms": 500,
  "storage_fault": {"delay_ms": 600}
}
JSON
echo "   (waiting 1s for the late call to truly end, then reading metrics...)"
sleep 1
curl -sS "$BASE_URL/api/drill/metrics" | pp
echo

echo "== 5) storage cap=1 + congest: 4 concurrent slow tiles =="
curl -sS -X POST "$BASE_URL/api/drill/batch" \
  -H 'Content-Type: application/json' \
  --data @- <<'JSON' | pp
{
  "tiles": ["congest-1", "congest-2", "congest-3", "congest-4"],
  "concurrency": 4,
  "storage_concurrency": 1,
  "storage_timeout_ms": 2000,
  "deadline_ms": 8000,
  "retry_quota": 0,
  "slot_full_policy": "congest",
  "slot_wait_ms": 0,
  "storage_fault": {"delay_ms": 250}
}
JSON
echo

echo "== 6) deadline cutoff: 150/500ms total, slow query layer =="
curl -sS -X POST "$BASE_URL/api/drill/batch" \
  -H 'Content-Type: application/json' \
  --data @- <<'JSON' | pp
{
  "tiles": ["deadline-cut"],
  "query_timeout_ms": 100,
  "storage_timeout_ms": 400,
  "deadline_ms": 500,
  "retry_quota": 5,
  "query_fault": {"delay_ms": 400}
}
JSON
echo

echo "== history / metrics =="
curl -sS "$BASE_URL/api/drill/history" | pp
curl -sS "$BASE_URL/api/meta" | pp
