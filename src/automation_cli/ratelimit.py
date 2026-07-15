"""Client-side rate limiting: polite first, obedient second.

Two mechanisms compose:

- TokenBucket: proactive. We never send faster than --rps even when the
  service is healthy; a well-behaved unattended client does not discover the
  rate limit by slamming into it.
- PauseGate: reactive, and process-wide. When ANY worker receives a 429, every
  worker stops sending until the Retry-After deadline. Without the shared gate,
  N workers take turns being throttled and the pool as a whole keeps hammering
  a server that just asked it to stop.

All waiting is sliced so a shutdown (SIGINT) interrupts promptly, and all
deadline math uses time.monotonic() — a wall-clock jump must not corrupt it.
"""

from __future__ import annotations

import threading
import time

_SLICE = 0.05  # seconds; max latency to notice shutdown while waiting


def sliced_wait(seconds: float, shutdown: threading.Event) -> bool:
    """Sleep up to `seconds`, waking early on shutdown. True if shutdown fired."""
    deadline = time.monotonic() + seconds
    while True:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            return shutdown.is_set()
        if shutdown.wait(timeout=min(_SLICE, remaining)):
            return True


class TokenBucket:
    """Blocking token bucket. rate=N tokens/sec, burst up to `capacity`."""

    def __init__(self, rate: float, capacity: float | None = None):
        if rate <= 0:
            raise ValueError("rate must be > 0")
        self.rate = rate
        self.capacity = capacity if capacity is not None else max(1.0, rate)
        self._tokens = self.capacity
        self._last = time.monotonic()
        self._lock = threading.Lock()

    def _refill(self) -> None:
        now = time.monotonic()
        self._tokens = min(self.capacity, self._tokens + (now - self._last) * self.rate)
        self._last = now

    def acquire(self, shutdown: threading.Event) -> bool:
        """Block until a token is available. True if acquired, False on shutdown."""
        while True:
            with self._lock:
                self._refill()
                if self._tokens >= 1.0:
                    self._tokens -= 1.0
                    return True
                needed = (1.0 - self._tokens) / self.rate
            if sliced_wait(needed, shutdown):
                return False


class PauseGate:
    """Process-wide 'stop sending' switch with a monotonic deadline."""

    def __init__(self):
        self._lock = threading.Lock()
        self._resume_at = 0.0

    def pause_for(self, seconds: float) -> None:
        with self._lock:
            # Extend, never shorten: overlapping 429s keep the later deadline.
            self._resume_at = max(self._resume_at, time.monotonic() + seconds)

    def seconds_remaining(self) -> float:
        with self._lock:
            return max(0.0, self._resume_at - time.monotonic())

    def wait_until_open(self, shutdown: threading.Event) -> bool:
        """Block while the gate is closed. True if we may send, False on shutdown."""
        while True:
            remaining = self.seconds_remaining()
            if remaining <= 0:
                return True
            if sliced_wait(remaining, shutdown):
                return False
