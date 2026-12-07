"""Exceptions raised by simulated layers.

The drill engine maps these onto stable per-layer reason codes that are
returned to the on-call operator.
"""

from __future__ import annotations


class LayerError(Exception):
    """Base class for a simulated layer attempt failure."""

    retryable: bool = True
    reason: str = "layer_error"
    status: int = 500

    def __init__(self, message: str = "", *, status: int | None = None) -> None:
        super().__init__(message or self.reason)
        if status is not None:
            self.status = status


class LayerTimeoutError(LayerError):
    """The layer itself reports a timeout (or the caller's race expired)."""

    retryable = True
    reason = "timeout"
    status = 504


class LayerTransientError(LayerError):
    """A temporary / retryable error (simulated 5xx / 503 style)."""

    retryable = True
    reason = "transient_error"
    status = 503


class LayerPermanentError(LayerError):
    """A non-retryable error (simulated 404 / 410 style)."""

    retryable = False
    reason = "permanent_error"
    status = 404
