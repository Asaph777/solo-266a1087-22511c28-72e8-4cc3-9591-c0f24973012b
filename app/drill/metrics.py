"""Process-wide drill counters and late-response observations."""

from __future__ import annotations

from collections import deque
from dataclasses import dataclass, field
from typing import Any


@dataclass
class DrillMetrics:
    batches: int = 0
    tiles_total: int = 0
    tiles_ok: int = 0
    tiles_failed: int = 0

    query_dispatches: int = 0
    storage_dispatches: int = 0
    quota_charged: int = 0

    late_query_responses: int = 0
    late_storage_responses: int = 0

    # Aggregated across all per-batch storage slot pools (the drill runs one
    # pool per batch, but the gauge lets operators watch slot occupancy).
    storage_slots_in_use: int = 0
    storage_slot_peak: int = 0
    storage_slot_rejected: int = 0
    storage_slot_wait_timeouts: int = 0
    storage_slot_acquired: int = 0
    storage_slot_released: int = 0

    late_events: deque[dict[str, Any]] = field(default_factory=lambda: deque(maxlen=100))

    def record_late(self, phase: str, event: dict[str, Any]) -> None:
        if phase == "storage":
            self.late_storage_responses += 1
        else:
            self.late_query_responses += 1
        self.late_events.append(event)

    def snapshot(self) -> dict[str, Any]:
        return {
            "batches": self.batches,
            "tiles_total": self.tiles_total,
            "tiles_ok": self.tiles_ok,
            "tiles_failed": self.tiles_failed,
            "query_dispatches": self.query_dispatches,
            "storage_dispatches": self.storage_dispatches,
            "quota_charged": self.quota_charged,
            "late_query_responses": self.late_query_responses,
            "late_storage_responses": self.late_storage_responses,
            "storage_slots_in_use": self.storage_slots_in_use,
            "storage_slot_peak": self.storage_slot_peak,
            "storage_slot_acquired": self.storage_slot_acquired,
            "storage_slot_released": self.storage_slot_released,
            "storage_slot_rejected": self.storage_slot_rejected,
            "storage_slot_wait_timeouts": self.storage_slot_wait_timeouts,
            "recent_late_events": list(self.late_events)[-20:],
        }
