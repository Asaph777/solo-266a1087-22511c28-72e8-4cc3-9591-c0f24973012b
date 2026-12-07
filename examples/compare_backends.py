#!/usr/bin/env python3
"""Compare the two storage backends with the SAME seeded replay and faults.

This runner is the operator-facing API example for the post-fix replay/typing
contract.  It drives two drill services that run the identical engine:

* ``--http-url``    : tile-drill with ``STORAGE_BACKEND=http`` -> the
                      standalone storage-sim over HTTP (Docker Compose default,
                      host port 8000 / compose network ``tile-drill:8000``);
* ``--inproc-url``  : tile-drill with the in-process StorageLayerSim
                      (Compose service ``tile-drill-inproc``, host port 8002);
* ``--storage-url`` : the storage-sim direct control API (host 8020 /
                      compose network ``storage-sim:8001``), used to cross-check
                      the executed-attempt log.

For every backend it replays one fixed-seed jitter batch twice with different
concurrency ordering and compares the per-(tile position, storage attempt)
script delays from the batch timeline; then it compares the coordinate maps
ACROSS the two backends and (when the storage direct API is reachable) against
``GET /control/attempts``.  It also verifies that script fault type wins over
HTTP status semantics on both backends and exercises the storage direct
``POST /tiles/{key}`` original-format sequence intake.

Stdlib only.  Exit code is 0 only when every enforced check passes.

Examples
--------
    # After `docker compose up --build` (host ports):
    python3 examples/compare_backends.py

    # Inside the compose network (the compare-runner profile does this):
    python3 examples/compare_backends.py \
        --http-url http://tile-drill:8000 \
        --inproc-url http://tile-drill-inproc:8000 \
        --storage-url http://storage-sim:8001

    # Local three-process smoke wiring:
    python3 examples/compare_backends.py \
        --http-url http://127.0.0.1:8102 \
        --inproc-url http://127.0.0.1:8100 \
        --storage-url http://127.0.0.1:8101
"""

from __future__ import annotations

import argparse
import json
import sys
import time
import urllib.error
import urllib.request

REPLAY_SEED = 20261207
TILE_COUNT = 8
TILES = [f"compare/tile-{i}" for i in range(TILE_COUNT)]


# ---------------------------------------------------------------------------
# Tiny HTTP helper (stdlib only)
# ---------------------------------------------------------------------------

def request(base_url: str, method: str, path: str, payload=None, timeout: float = 60.0):
    url = base_url.rstrip("/") + path
    data = None
    headers = {"Accept": "application/json"}
    if payload is not None:
        data = json.dumps(payload, ensure_ascii=False).encode("utf-8")
        headers["Content-Type"] = "application/json"
    req = urllib.request.Request(url, data=data, headers=headers, method=method)
    try:
        with urllib.request.urlopen(req, timeout=timeout) as resp:
            body = resp.read().decode("utf-8")
            return resp.status, (json.loads(body) if body else {})
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body}
    except OSError as exc:
        return 0, {"error": str(exc)}


def wait_health(base_url: str, name: str, tries: int = 60, delay: float = 0.5) -> dict | None:
    for _ in range(tries):
        status, body = request(base_url, "GET", "/healthz", timeout=3)
        if status == 200:
            print(f"  [up] {name} {base_url} -> storage_backend={body.get('storage_backend')}")
            return body
        time.sleep(delay)
    print(f"  [DOWN] {name} {base_url} did not become healthy")
    return None


# ---------------------------------------------------------------------------
# Check bookkeeping
# ---------------------------------------------------------------------------

class Report:
    def __init__(self) -> None:
        self.passed = 0
        self.failed = 0
        self.lines: list[str] = []

    def check(self, ok: bool, label: str, detail: str = "") -> None:
        mark = "PASS" if ok else "FAIL"
        if ok:
            self.passed += 1
        else:
            self.failed += 1
        line = f"  [{mark}] {label}" + (f" -- {detail}" if detail and not ok else "")
        print(line)
        self.lines.append(line)

    def skip(self, label: str, detail: str = "") -> None:
        print(f"  [SKIP] {label}" + (f" -- {detail}" if detail else ""))


# ---------------------------------------------------------------------------
# Extract coordinate -> adopted delay map from a drill batch report
# ---------------------------------------------------------------------------

def storage_delay_map(report: dict) -> dict[int, list[dict]]:
    """tile position -> storage dispatch attempts [{attempt, delay_ms, outcome}]."""
    mapping: dict[int, list[dict]] = {}
    for pos, tile in enumerate(report.get("results", [])):
        rows = []
        for event in tile.get("events", []):
            if event.get("phase") == "storage" and event.get("kind") == "dispatch":
                rows.append({
                    "attempt": event.get("attempt"),
                    "delay_ms": event.get("delay_ms"),
                    "outcome": event.get("outcome"),
                })
        mapping[pos] = rows
    return mapping


def replay_payload(*, concurrency: int, cap: int) -> dict:
    return {
        "tiles": TILES,
        "seed": REPLAY_SEED,
        "concurrency": concurrency,
        "storage_concurrency": cap,
        "query_timeout_ms": 2000,
        "storage_timeout_ms": 3000,
        "deadline_ms": 15000,
        "retry_quota": 0,
        "slot_full_policy": "wait",
        "slot_wait_ms": 8000,
        "storage_fault": {"delay_ms": 15, "jitter_ms": 60, "fail_times": 0},
    }


def run_replay_pair(base_url: str, name: str, rep: Report) -> dict | None:
    """Run the seeded replay twice with opposite ordering; return coord map."""
    print(f"\n── replay determinism on {name} ({base_url}) ──")
    s1, r1 = request(base_url, "POST", "/api/drill/batch",
                     replay_payload(concurrency=8, cap=8))
    if s1 != 200:
        rep.check(False, f"{name} replay run A accepted", f"HTTP {s1} {r1}")
        return None
    s2, r2 = request(base_url, "POST", "/api/drill/batch",
                     replay_payload(concurrency=1, cap=1))
    if s2 != 200:
        rep.check(False, f"{name} replay run B accepted", f"HTTP {s2} {r2}")
        return None

    map_a = storage_delay_map(r1)
    map_b = storage_delay_map(r2)
    rep.check(r1.get("ok") == TILE_COUNT and r1.get("failed") == 0,
              f"{name} parallel replay all ok", f"ok={r1.get('ok')} failed={r1.get('failed')}")
    rep.check(r2.get("ok") == TILE_COUNT and r2.get("failed") == 0,
              f"{name} serial replay all ok", f"ok={r2.get('ok')} failed={r2.get('failed')}")
    rep.check(map_a == map_b,
              f"{name} same seed -> identical per-position/attempt delays "
              "under concurrency 8 vs 1")
    # Every coordinate must carry a numeric resolved delay and the jitter must
    # actually spread across positions.
    delays = [row["delay_ms"] for rows in map_a.values() for row in rows]
    rep.check(all(isinstance(d, (int, float)) for d in delays) and len(delays) == TILE_COUNT,
              f"{name} timeline exposes one resolved delay per tile")
    if delays:
        spread = max(delays) - min(delays)
        rep.check(spread > 10, f"{name} jitter spreads across positions (spread={spread:.2f}ms)")
    print(f"    coordinate delays (pos: delay_ms): "
          + ", ".join(f"{pos}={rows[0]['delay_ms']:.2f}" for pos, rows in sorted(map_a.items())))
    return {"map": map_a, "batch_parallel": r1["batch_id"],
            "batch_serial": r2["batch_id"], "seed_echo": r1.get("config", {}).get("seed")}


def check_fault_typing(base_url: str, name: str, rep: Report) -> None:
    print(f"\n── fault typing on {name} ({base_url}) ──")

    # 1) Permanent script fault carried by the default HTTP 503.
    payload = {
        "tiles": ["cmp-perm-503"],
        "seed": REPLAY_SEED + 1,
        "concurrency": 1, "storage_concurrency": 1,
        "query_timeout_ms": 1000, "storage_timeout_ms": 1000,
        "deadline_ms": 5000, "retry_quota": 3,
        "storage_fault": {"delay_ms": 2, "fail_times": 1, "fail_kind": "permanent"},
    }
    status, body = request(base_url, "POST", "/api/drill/batch", payload)
    tile = body.get("results", [{}])[0] if status == 200 else {}
    rep.check(status == 200, f"{name} permanent/503 batch accepted", f"HTTP {status}")
    rep.check(tile.get("reason") == "storage_permanent_error"
              and tile.get("storage_attempts") == 1
              and tile.get("quota_charged") == 0,
              f"{name} permanent script behind HTTP 503 is terminal (no retry)",
              f"reason={tile.get('reason')} s={tile.get('storage_attempts')} "
              f"charged={tile.get('quota_charged')}")

    # 2) Permanent script fault carried by HTTP 200 (strongest mismatch).
    payload = {
        "tiles": ["cmp-perm-200"],
        "seed": REPLAY_SEED + 2,
        "concurrency": 1, "storage_concurrency": 1,
        "deadline_ms": 5000, "retry_quota": 5,
        "storage_fault": {"sequence": [
            {"outcome": "permanent", "status": 200, "message": "perm as 200"}]},
    }
    status, body = request(base_url, "POST", "/api/drill/batch", payload)
    tile = body.get("results", [{}])[0] if status == 200 else {}
    rep.check(tile.get("reason") == "storage_permanent_error"
              and tile.get("storage_attempts") == 1,
              f"{name} permanent script behind HTTP 200 still terminal",
              f"reason={tile.get('reason')} s={tile.get('storage_attempts')}")

    # 3) Transient script fault disguised as HTTP 404 -> retry then recover.
    payload = {
        "tiles": ["cmp-trans-404"],
        "seed": REPLAY_SEED + 3,
        "concurrency": 1, "storage_concurrency": 1,
        "deadline_ms": 5000, "retry_quota": 1,
        "storage_fault": {"sequence": [
            {"outcome": "transient", "status": 404, "message": "temp as 404"},
            {"outcome": "ok", "delay_ms": 2}]},
    }
    status, body = request(base_url, "POST", "/api/drill/batch", payload)
    tile = body.get("results", [{}])[0] if status == 200 else {}
    rep.check(tile.get("status") == "ok"
              and tile.get("storage_attempts") == 2
              and tile.get("quota_charged") == 1,
              f"{name} transient script behind HTTP 404 is retried and recovers",
              f"status={tile.get('status')} s={tile.get('storage_attempts')} "
              f"charged={tile.get('quota_charged')} reason={tile.get('reason')}")


def cross_check_storage_log(storage_url: str, http_info: dict, rep: Report) -> None:
    print(f"\n── storage-sim attempt log cross-check ({storage_url}) ──")
    status, body = request(storage_url, "GET", "/healthz", timeout=5)
    if status != 200:
        rep.skip("storage direct API unreachable", f"HTTP {status}")
        return

    seed = http_info["seed_echo"] or REPLAY_SEED
    status, listing = request(
        storage_url, "GET",
        f"/control/attempts?seed={seed}&limit=1000", timeout=10,
    )
    if status != 200:
        rep.check(False, "GET /control/attempts", f"HTTP {status} {listing}")
        return

    records = listing.get("attempts", [])
    by_batch: dict[str, dict[tuple[int, int], float]] = {}
    for rec in records:
        by_batch.setdefault(rec.get("batch_id"), {})[
            (rec.get("tile_position"), rec.get("attempt_index"))
        ] = rec.get("delay_ms")

    for tag, bid_key, map_key in (
        ("parallel run", "batch_parallel", "map"),
        ("serial run", "batch_serial", "map"),
    ):
        bid = http_info[bid_key]
        log_map = by_batch.get(bid)
        rep.check(log_map is not None and len(log_map) == TILE_COUNT,
                  f"storage log has {TILE_COUNT} executed attempts for HTTP {tag} {bid}",
                  f"found {len(log_map) if log_map else 0}")
        if log_map is None:
            continue
        drill_map = http_info[map_key]
        mismatches = []
        for pos, rows in drill_map.items():
            drill_delay = rows[0]["delay_ms"]
            log_delay = log_map.get((pos, 0))
            if log_delay is None or abs(float(log_delay) - float(drill_delay)) > 1e-6:
                mismatches.append((pos, drill_delay, log_delay))
        rep.check(not mismatches,
                  f"HTTP drill events == storage adopted delays for {tag}",
                  f"mismatches={mismatches[:3]}")

    # Direct storage intake of the original fault sequence + queryable record.
    batch_id = "compare-direct-seq"
    status, body = request(storage_url, "POST", "/tiles/compare/direct-seq", {
        "sequence": [{"outcome": "permanent", "status": 503,
                      "message": "compare direct original sequence"}],
        "seed": REPLAY_SEED + 9, "tile_position": 0, "attempt_index": 0,
        "batch_id": batch_id,
    }, timeout=10)
    rep.check(status == 503 and body.get("fault_outcome") == "permanent",
              "storage direct POST accepts original sequence and types permanent/503",
              f"HTTP {status} body={str(body)[:160]}")
    status, listing = request(
        storage_url, "GET", f"/control/attempts?batch_id={batch_id}", timeout=10)
    recs = listing.get("attempts", []) if status == 200 else []
    rep.check(len(recs) == 1 and recs[0]["script_outcome"] == "permanent"
              and recs[0]["http_status"] == 503 and recs[0]["delay_ms"] == 0.0,
              "storage /control/attempts records the adopted script delay/type",
              f"records={recs}")


def main() -> int:
    parser = argparse.ArgumentParser(description=__doc__,
                                     formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--http-url", default="http://127.0.0.1:8000",
                        help="drill service using the HTTP storage backend")
    parser.add_argument("--inproc-url", default="http://127.0.0.1:8002",
                        help="drill service using the in-process storage backend")
    parser.add_argument("--storage-url", default="http://127.0.0.1:8020",
                        help="storage-sim direct control API (optional cross-check)")
    parser.add_argument("--skip-storage-log", action="store_true",
                        help="do not query the storage direct API")
    args = parser.parse_args()

    rep = Report()
    print("== tile-retry drill: two-backend replay & fault-typing comparison ==")
    print(f"   http-backend drill : {args.http_url}")
    print(f"   inproc-backend drill: {args.inproc_url}")
    print(f"   storage direct API  : {args.storage_url if not args.skip_storage_log else '(skipped)'}")
    print(f"   fixed replay seed   : {REPLAY_SEED} ({TILE_COUNT} tiles)\n")

    http_health = wait_health(args.http_url, "tile-drill(HTTP)")
    inproc_health = wait_health(args.inproc_url, "tile-drill(in-process)")

    http_info = run_replay_pair(args.http_url, "HTTP-backend", rep) if http_health else None
    inproc_info = run_replay_pair(args.inproc_url, "inproc-backend", rep) if inproc_health else None

    if http_info and inproc_info:
        cross = http_info["map"] == inproc_info["map"]
        rep.check(cross,
                  "SAME seed+inputs -> identical coordinate delays on HTTP vs in-process backend")
        if not cross:
            for pos in sorted(set(http_info["map"]) | set(inproc_info["map"])):
                print(f"    pos={pos} http={http_info['map'].get(pos)} "
                      f"inproc={inproc_info['map'].get(pos)}")

    if http_health:
        check_fault_typing(args.http_url, "HTTP-backend", rep)
    if inproc_health:
        check_fault_typing(args.inproc_url, "inproc-backend", rep)

    if http_info and not args.skip_storage_log:
        cross_check_storage_log(args.storage_url, http_info, rep)

    print(f"\n== compare done: {rep.passed} checks passed, {rep.failed} failed ==")
    return 1 if rep.failed else 0


if __name__ == "__main__":
    sys.exit(main())
