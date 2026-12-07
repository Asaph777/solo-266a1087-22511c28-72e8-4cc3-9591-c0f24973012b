"""Fault injection scripts shared by the query layer and the storage layer.

A :class:`FaultScript` describes what one simulated layer does on each
attempt.  Three mechanisms can be combined:

* ``delay_ms`` / ``jitter_ms`` -- every attempt sleeps for the base delay
  plus optional uniform jitter.  When the delay exceeds the layer timeout the
  caller's timeout race fires first, which is exactly how "slow response" is
  drilled.
* ``fail_times`` + ``fail_kind`` -- the first N attempts fail with a
  transient / permanent / timeout outcome.
* ``sequence`` -- an explicit per-attempt outcome list; entries take
  precedence over ``fail_times``.  This lets a drill script express e.g.
  "first attempt slow-then-error, second attempt ok".

The same object is serialised to JSON and forwarded to the standalone
``storage-sim`` FastAPI service via the ``X-Fault-Script`` header, so both
layers interpret faults identically.
"""

from __future__ import annotations

import random
from dataclasses import dataclass, field
from typing import Any

OUTCOME_OK = "ok"
OUTCOME_TRANSIENT = "transient"
OUTCOME_PERMANENT = "permanent"
OUTCOME_TIMEOUT = "timeout"

VALID_OUTCOMES = {OUTCOME_OK, OUTCOME_TRANSIENT, OUTCOME_PERMANENT, OUTCOME_TIMEOUT}
VALID_FAIL_KINDS = {OUTCOME_TRANSIENT, OUTCOME_PERMANENT, OUTCOME_TIMEOUT}

# Stable layer tags used in the coordinate-keyed replay seed.  They are not the
# human-facing layer names; they only namespace the deterministic RNG key.
SEED_LAYER_QUERY = "query"
SEED_LAYER_STORAGE = "storage"

REPLAY_KEY_VERSION = "tile-drill-replay-v1"


def coordinate_seed_key(
    seed: int | str | None,
    tile_position: int,
    layer: str,
    attempt_index: int,
) -> str:
    """Build the order-independent RNG key for one concrete attempt.

    The key is the exact correlation identity used by the replay contract:
    ``(batch seed, tile position inside the request tiles list, layer,
    0-based attempt ordinal)``.  It never depends on coroutine scheduling or
    on which tile happened to acquire a slot first, so the same coordinates
    always resolve the same jitter even when concurrency ordering changes.
    """
    seed_part = "none" if seed is None else str(seed)
    return (
        f"{REPLAY_KEY_VERSION}|seed={seed_part}|pos={int(tile_position)}"
        f"|layer={layer}|attempt={int(attempt_index)}"
    )


def coordinate_rng(
    seed: int | str | None,
    tile_position: int,
    layer: str,
    attempt_index: int,
) -> random.Random:
    """A fresh :class:`random.Random` seeded from the stable coordinate key."""
    return random.Random(
        coordinate_seed_key(seed, tile_position, layer, attempt_index)
    )


def resolve_attempt(
    script: "FaultScript",
    *,
    seed: int | str | None,
    tile_position: int,
    layer: str,
    attempt_index: int,
) -> "AttemptSpec":
    """Resolve one attempt with the deterministic coordinate-keyed RNG."""
    return script.attempt(
        attempt_index,
        coordinate_rng(seed, tile_position, layer, attempt_index),
    )


def _non_negative_float(value: Any, default: float = 0.0) -> float:
    try:
        result = float(value)
    except (TypeError, ValueError):
        return default
    if result != result or result in (float("inf"), float("-inf")):
        return default
    return max(0.0, result)


def _non_negative_int(value: Any, default: int = 0) -> int:
    try:
        return max(0, int(value))
    except (TypeError, ValueError):
        return default


@dataclass(frozen=True)
class AttemptSpec:
    """Resolved behaviour for one concrete attempt of a layer."""

    outcome: str = OUTCOME_OK
    delay_ms: float = 0.0
    message: str = ""
    status: int = 503

    @property
    def ok(self) -> bool:
        return self.outcome == OUTCOME_OK


@dataclass
class FaultScript:
    delay_ms: float = 0.0
    jitter_ms: float = 0.0
    fail_times: int = 0
    fail_kind: str = OUTCOME_TRANSIENT
    fail_delay_ms: float | None = None
    error_status: int = 503
    error_message: str = "injected simulated fault"
    sequence: list[dict[str, Any]] = field(default_factory=list)

    @classmethod
    def from_dict(cls, data: dict[str, Any] | None) -> "FaultScript":
        """Build a script from a request / header JSON mapping.

        Lenient about missing/garbage values because it is also used to parse
        fault directives arriving through HTTP headers.  The pydantic request
        schema performs strict validation on the public batch API.
        """
        if not data:
            return cls()
        if not isinstance(data, dict):
            raise ValueError("fault script must be a JSON object")

        fail_kind = str(data.get("fail_kind", OUTCOME_TRANSIENT)).lower()
        if fail_kind not in VALID_FAIL_KINDS:
            fail_kind = OUTCOME_TRANSIENT

        raw_sequence = data.get("sequence") or []
        sequence: list[dict[str, Any]] = []
        if isinstance(raw_sequence, list):
            for entry in raw_sequence:
                if isinstance(entry, dict):
                    sequence.append(dict(entry))

        fail_delay = data.get("fail_delay_ms")
        return cls(
            delay_ms=_non_negative_float(data.get("delay_ms", 0.0)),
            jitter_ms=_non_negative_float(data.get("jitter_ms", 0.0)),
            fail_times=_non_negative_int(data.get("fail_times", 0)),
            fail_kind=fail_kind,
            fail_delay_ms=(
                None if fail_delay is None else _non_negative_float(fail_delay)
            ),
            error_status=int(_non_negative_int(data.get("error_status", 503), 503))
            or 503,
            error_message=str(data.get("error_message", "injected simulated fault"))[:500],
            sequence=sequence,
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "delay_ms": self.delay_ms,
            "jitter_ms": self.jitter_ms,
            "fail_times": self.fail_times,
            "fail_kind": self.fail_kind,
            "fail_delay_ms": self.fail_delay_ms,
            "error_status": self.error_status,
            "error_message": self.error_message,
            "sequence": self.sequence,
        }

    def attempt(
        self, index: int, rng: random.Random | None = None
    ) -> AttemptSpec:
        """Resolve the behaviour of attempt ``index`` (0-based)."""
        rng = rng or random.Random()
        base_delay = self.delay_ms
        if self.jitter_ms > 0:
            base_delay += rng.uniform(0.0, self.jitter_ms)

        if 0 <= index < len(self.sequence):
            entry = self.sequence[index] or {}
            outcome = str(entry.get("outcome", OUTCOME_OK)).lower()
            if outcome not in VALID_OUTCOMES:
                outcome = OUTCOME_TRANSIENT
            delay = entry.get("delay_ms")
            delay_ms = base_delay if delay is None else _non_negative_float(delay)
            status = int(_non_negative_int(entry.get("status"), self.error_status))
            message = str(entry.get("message", self.error_message))
            return AttemptSpec(outcome, delay_ms, message, status or 503)

        if index < self.fail_times:
            delay_ms = (
                self.fail_delay_ms
                if self.fail_delay_ms is not None
                else base_delay
            )
            return AttemptSpec(
                outcome=self.fail_kind,
                delay_ms=delay_ms,
                message=f"{self.error_message} (attempt {index + 1}/{self.fail_times})",
                status=self.error_status,
            )

        return AttemptSpec(OUTCOME_OK, base_delay, "", 200)
