"""The shipped examples/scenarios.json must pass their embedded checks
against the real FastAPI app.  This keeps the callable samples honest."""

import importlib.util
import json
import time
from pathlib import Path

import pytest
from fastapi.testclient import TestClient

from app.drill.main import create_app

ROOT = Path(__file__).resolve().parent.parent
SCENARIO_FILE = ROOT / "examples" / "scenarios.json"
SCENARIOS = json.loads(SCENARIO_FILE.read_text(encoding="utf-8"))

_spec = importlib.util.spec_from_file_location(
    "drill_demo", ROOT / "examples" / "drill_demo.py"
)
drill_demo = importlib.util.module_from_spec(_spec)
assert _spec.loader is not None
_spec.loader.exec_module(drill_demo)


@pytest.fixture
def client():
    app = create_app()
    with TestClient(app) as c:
        yield c


@pytest.mark.parametrize(
    "scenario", SCENARIOS, ids=[s["name"] for s in SCENARIOS]
)
def test_every_shipped_scenario_passes_its_checks(client, scenario):
    r = client.post("/api/drill/batch", json=scenario["payload"])
    assert r.status_code == 200, r.text
    report = r.json()

    if scenario.get("wait_ms"):
        time.sleep(scenario["wait_ms"] / 1000.0)

    metrics = None
    if any(c["type"] == "metrics" for c in scenario.get("checks", [])):
        metrics = client.get("/api/drill/metrics").json()

    failures = []
    for check in scenario.get("checks", []):
        ok, detail = drill_demo.check_one(check, report, metrics)
        if not ok:
            failures.append(detail)
    assert not failures, f"scenario {scenario['name']} failed:\n" + "\n".join(failures)
