"""Storage concurrency slot pool.

The pool is the drill's "存储并发上限" enforcement point for one batch.

Hard rule (see task specification): a slot is returned only when the storage
call has *actually ended*.  The engine therefore releases a
:class:`SlotToken` from the attempt task's done callback when a caller-side
timeout raced ahead; it never releases the slot merely because the timeout
fired.  A late response is observed for metrics but can never mutate the
already-finalised tile result.
"""

from __future__ import annotations

import asyncio
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from .metrics import DrillMetrics


class SlotError(Exception):
    """Base class for slot acquisition failures."""


class SlotCongested(SlotError):
    """All slots are occupied and the policy is ``congest``."""


class SlotWaitTimeout(SlotError):
    """All slots are occupied and the wait budget elapsed."""


class SlotToken:
    """An acquired storage slot.  ``release`` is idempotent."""

    __slots__ = ("_pool", "_released")

    def __init__(self, pool: "SlotPool") -> None:
        self._pool = pool
        self._released = False

    def release(self) -> None:
        if self._released:
            return
        self._released = True
        self._pool._release_slot()


class SlotPool:
    def __init__(
        self,
        max_concurrency: int,
        metrics: "DrillMetrics | None" = None,
        name: str = "storage",
    ) -> None:
        self.max = max(1, int(max_concurrency))
        self.name = name
        self._semaphore = asyncio.Semaphore(self.max)
        self.metrics = metrics

        # Observable gauge (mirrors the semaphore but is easy to assert on).
        self.in_use = 0
        self.peak = 0
        self.total_acquired = 0
        self.total_rejected = 0
        self.total_wait_timeouts = 0

    @property
    def available(self) -> int:
        return self.max - self.in_use

    async def acquire(self, policy: str, wait_timeout_ms: float) -> SlotToken:
        """Acquire one slot.

        * ``policy="congest"``: raise :class:`SlotCongested` immediately when
          the cap is reached.
        * ``policy="wait"``: wait up to ``wait_timeout_ms`` for a slot, then
          raise :class:`SlotWaitTimeout`.
        """
        if policy == "congest":
            # No await between this check and the fast-path acquire below, so
            # the check-and-take is atomic on the event loop.
            if self._semaphore.locked():
                self.total_rejected += 1
                if self.metrics is not None:
                    self.metrics.storage_slot_rejected += 1
                raise SlotCongested(
                    f"{self.name} concurrency cap {self.max} reached; "
                    "slot_full_policy=congest"
                )
            await self._semaphore.acquire()
        else:
            timeout_s = max(0.0, float(wait_timeout_ms)) / 1000.0
            if timeout_s <= 0.0:
                if self._semaphore.locked():
                    self.total_wait_timeouts += 1
                    if self.metrics is not None:
                        self.metrics.storage_slot_wait_timeouts += 1
                    raise SlotWaitTimeout(
                        f"{self.name} slot unavailable and slot_wait_ms=0"
                    )
                await self._semaphore.acquire()
            else:
                try:
                    await asyncio.wait_for(
                        self._semaphore.acquire(), timeout=timeout_s
                    )
                except asyncio.TimeoutError as exc:
                    self.total_wait_timeouts += 1
                    if self.metrics is not None:
                        self.metrics.storage_slot_wait_timeouts += 1
                    raise SlotWaitTimeout(
                        f"waited {wait_timeout_ms:.0f}ms for a {self.name} slot "
                        f"(cap={self.max}) without success"
                    ) from exc

        self.in_use += 1
        self.peak = max(self.peak, self.in_use)
        self.total_acquired += 1
        if self.metrics is not None:
            self.metrics.storage_slots_in_use += 1
            self.metrics.storage_slot_peak = max(
                self.metrics.storage_slot_peak, self.in_use
            )
            self.metrics.storage_slot_acquired += 1
        return SlotToken(self)

    def _release_slot(self) -> None:
        self.in_use = max(0, self.in_use - 1)
        self._semaphore.release()
        if self.metrics is not None:
            self.metrics.storage_slots_in_use = max(
                0, self.metrics.storage_slots_in_use - 1
            )
            self.metrics.storage_slot_released += 1
