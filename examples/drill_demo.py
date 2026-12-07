#!/usr/bin/env python3
"""Callable drill sample runner for the tile retry fault-drill platform.

Zero third-party dependencies (Python standard library only).  It loads
``scenarios.json``, posts each scenario to the running FastAPI drill service,
prints the per-tile outcome table and evaluates the embedded checks so the
same script doubles as an end-to-end self-check.

Examples
--------
    # against a locally started uvicorn / docker compose published port
    python3 examples/drill_demo.py
    python3 examples/drill_demo.py --base-url http://127.0.0.1:8000
    python3 examples/drill_demo.py --scenario shared-quota
    BASE_URL=http://tile-drill:8000 python3 examples/drill_demo.py
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import time
import urllib.error
import urllib.request
from pathlib import Path

SCENARIO_FILE = Path(__file__).resolve().parent / "scenarios.json"


def http_request(base_url: str, method: str, path: str, payload=None, timeout: float = 30.0):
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
            return resp.status, json.loads(body) if body else {}
    except urllib.error.HTTPError as exc:
        body = exc.read().decode("utf-8", errors="replace")
        try:
            return exc.code, json.loads(body)
        except json.JSONDecodeError:
            return exc.code, {"raw": body}


def get_tile(report: dict, tile_id: str) -> dict | None:
    for tile in report.get("results", []):
        if tile.get("tile_id") == tile_id:
            return tile
    return None


_OPS = {
    "eq": lambda a, b: a == b,
    "ne": lambda a, b: a != b,
    "ge": lambda a, b: a >= b,
    "le": lambda a, b: a <= b,
    "gt": lambda a, b: a > b,
    "lt": lambda a, b: a < b,
}


def check_one(check: dict, report: dict, metrics: dict | None) -> tuple[bool, str]:
    kind = check["type"]

    if kind == "summary":
        if report.get("ok") != check["ok"] or report.get("failed") != check["failed"]:
            return False, (
                f"summary ok/failed={report.get('ok')}/{report.get('failed')} "
                f"expected {check['ok']}/{check['failed']}"
            )
        return True, f"summary {check['ok']} ok / {check['failed']} failed"

    if kind == "tile":
        tile = get_tile(report, check["tile_id"])
        if tile is None:
            return False, f"tile {check['tile_id']} not in results"
        for field in ("status", "reason", "failed_layer", "query_attempts",
                      "storage_attempts", "quota_charged", "quota_remaining",
                      "late_responses"):
            if field in check and tile.get(field) != check[field]:
                return False, (f"{check['tile_id']}.{field}={tile.get(field)!r} "
                               f"expected {check[field]!r}")
        return True, (f"{check['tile_id']}: status={tile['status']} "
                      f"q={tile['query_attempts']} s={tile['storage_attempts']} "
                      f"charged={tile['quota_charged']} reason={tile.get('reason')}")

    if kind == "tile_field":
        tile = get_tile(report, check["tile_id"])
        if tile is None:
            return False, f"tile {check['tile_id']} not in results"
        op = _OPS[check.get("op", "eq")]
        actual = tile.get(check["field"])
        if not op(actual, check["value"]):
            return False, (
                f"{check['tile_id']}.{check['field']}={actual!r} "
                f"{check.get('op', 'eq')} {check['value']!r} failed"
            )
        return True, f"{check['tile_id']}.{check['field']}={actual} " \
                     f"{check.get('op', 'eq')} {check['value']}"

    if kind == "aggregate":
        total = sum(t.get(check["field"], 0) for t in report.get("results", []))
        op = _OPS[check.get("op", "eq")]
        if not op(total, check["eq"]):
            return False, (
                f"aggregate {check['field']} sum={total} "
                f"expected {check.get('op', 'eq')} {check['eq']}"
            )
        return True, f"aggregate {check['field']} sum={total}"

    if kind == "tile_reason_count":
        count = sum(1 for t in report.get("results", []) if t.get("reason") == check["reason"])
        if count != check["count"]:
            return False, f"reason {check['reason']} count={count} expected {check['count']}"
        return True, f"{count} tile(s) with reason={check['reason']}"

    if kind == "report":
        actual = report.get(check["field"])
        op = _OPS[check.get("op", "eq")]
        if not op(actual, check["eq"]):
            return False, (
                f"report.{check['field']}={actual!r} "
                f"expected {check.get('op', 'eq')} {check['eq']!r}"
            )
        return True, f"report.{check['field']}={actual}"

    if kind == "metrics":
        if metrics is None:
            return False, "metrics unavailable"
        actual = metrics.get(check["field"])
        op = _OPS[check.get("op", "eq")]
        if actual is None or not op(actual, check["value"]):
            return False, (
                f"metrics.{check['field']}={actual!r} "
                f"expected {check.get('op', 'eq')} {check['value']!r}"
            )
        return True, f"metrics.{check['field']}={actual}"

    return False, f"unknown check type: {kind}"


def print_tile_table(report: dict) -> None:
    print("    瓦片".ljust(20), "结果".ljust(7), "原因".ljust(26),
          "Q实发".ljust(6), "S实发".ljust(6), "扣额度".ljust(8), "耗时ms")
    for t in report.get("results", []):
        print("    " + str(t["tile_id"]).ljust(18),
              t["status"].ljust(7),
              str(t.get("reason") or "-").ljust(26),
              str(t["query_attempts"]).ljust(6),
              str(t["storage_attempts"]).ljust(6),
              f"{t['quota_charged']}/{t['quota_limit']}".ljust(8),
              t["elapsed_ms"])


def main() -> int:
    parser = argparse.ArgumentParser(description="Run tile-retry drill scenarios")
    parser.add_argument("--base-url", default=os.getenv("BASE_URL", "http://127.0.0.1:8000"))
    parser.add_argument("--scenario", default=None, help="only run scenarios whose name contains this")
    parser.add_argument("--list", action="store_true", help="list scenario names and exit")
    parser.add_argument("--timeout", type=float, default=30.0)
    args = parser.parse_args()

    scenarios = json.loads(SCENARIO_FILE.read_text(encoding="utf-8"))
    if args.list:
        for sc in scenarios:
            print(f"{sc['name']:<32} {sc['title']}")
        return 0

    selected = [sc for sc in scenarios
                if args.scenario is None or args.scenario in sc["name"]]
    if not selected:
        print(f"no scenario matches {args.scenario!r}")
        return 2

    print(f"== tile-retry-drill demo against {args.base_url} ==")
    status, health = http_request(args.base_url, "GET", "/healthz", timeout=5)
    if status != 200:
        print(f"ERROR: service not reachable (healthz HTTP {status}): {health}")
        print("Start it with: docker compose up --build  (or uvicorn app.drill.main:app)")
        return 2
    print(f"healthz: {health}\n")

    failures = 0
    passed_checks = 0
    for sc in selected:
        print(f"── [{sc['name']}] {sc['title']}")
        t0 = time.perf_counter()
        status_code, report = http_request(
            args.base_url, "POST", "/api/drill/batch", sc["payload"], timeout=args.timeout
        )
        if status_code != 200:
            print(f"  HTTP {status_code}: {json.dumps(report, ensure_ascii=False)[:600]}")
            failures += len(sc.get("checks", [])) or 1
            continue
        print_tile_table(report)
        if sc.get("wait_ms"):
            time.sleep(sc["wait_ms"] / 1000.0)
        metrics = None
        if any(c["type"] == "metrics" for c in sc.get("checks", [])):
            _, metrics = http_request(args.base_url, "GET", "/api/drill/metrics", timeout=5)
        for check in sc.get("checks", []):
            ok, detail = check_one(check, report, metrics)
            mark = "PASS" if ok else "FAIL"
            if ok:
                passed_checks += 1
            else:
                failures += 1
            print(f"  [{mark}] {detail}")
        print(f"  batch elapsed {report.get('elapsed_ms')}ms "
              f"(wall { (time.perf_counter()-t0)*1000:.0f}ms)\n")

    print(f"== done: {passed_checks} checks passed, {failures} failed ==")
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
