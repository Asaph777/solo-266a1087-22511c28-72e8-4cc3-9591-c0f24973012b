"""Unit tests for the shared fault script resolution."""

import random

from app.common.faults import FaultScript


def test_sequence_takes_precedence_over_fail_times():
    script = FaultScript(
        delay_ms=10,
        fail_times=5,
        sequence=[
            {"outcome": "transient", "delay_ms": 1},
            {"outcome": "timeout", "delay_ms": 2},
            {"outcome": "permanent", "status": 404},
            {"outcome": "ok"},
        ],
    )
    specs = [script.attempt(i, random.Random(0)) for i in range(4)]
    assert [s.outcome for s in specs] == [
        "transient", "timeout", "permanent", "ok"
    ]
    assert specs[0].delay_ms == 1
    assert specs[1].delay_ms == 2
    assert specs[2].status == 404
    # Beyond the sequence length the script falls back to fail_times / ok.
    # attempt index 4 is still within fail_times=5 -> transient.
    assert script.attempt(4, random.Random(0)).outcome == "transient"
    assert script.attempt(5, random.Random(0)).outcome == "ok"


def test_fail_times_produces_kinds_then_ok():
    script = FaultScript(delay_ms=5, fail_times=2, fail_kind="transient")
    assert script.attempt(0).outcome == "transient"
    assert script.attempt(1).outcome == "transient"
    assert script.attempt(2).outcome == "ok"
    assert script.attempt(0).delay_ms == 5


def test_fail_delay_overrides_base_delay_for_failures():
    script = FaultScript(delay_ms=500, fail_times=1, fail_delay_ms=3)
    assert script.attempt(0).delay_ms == 3
    assert script.attempt(1).delay_ms == 500


def test_from_dict_is_lenient_and_roundtrips():
    script = FaultScript.from_dict({
        "delay_ms": "12.5",
        "jitter_ms": -5,
        "fail_times": "2",
        "fail_kind": "bogus",
        "sequence": [{"outcome": "weird"}],
    })
    assert script.delay_ms == 12.5
    assert script.jitter_ms == 0.0
    assert script.fail_times == 2
    assert script.fail_kind == "transient"  # invalid enum falls back
    assert script.sequence[0]["outcome"] == "weird"
    again = FaultScript.from_dict(script.to_dict())
    assert again.delay_ms == script.delay_ms
    assert again.fail_times == script.fail_times


def test_empty_and_none_script_is_healthy():
    assert FaultScript.from_dict(None).attempt(0).ok
    assert FaultScript.from_dict({}).attempt(3).ok
