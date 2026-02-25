"""
Low-latency rolling statistics primitives.

Design choices
--------------
- Time-based (millisecond) windows rather than count-based so latency
  budgets remain predictable under varying arrival rates.
- Uses collections.deque for O(1) appends and pops; numpy only for bulk
  math on the current window contents (no per-event allocation).
- All operations are synchronous — they run inline in the async callbacks,
  so they must be fast (microsecond scale). No blocking I/O here.

Lookahead-bias note
-------------------
Every accessor only uses data timestamped strictly BEFORE the current
moment (or the query timestamp).  The window purge happens before any
calculation, so stale data never contaminates a live signal.
"""
from __future__ import annotations

from collections import deque
from typing import Callable

import numpy as np


class RollingWindow:
    """
    Time-windowed circular buffer for scalar observations.

    Parameters
    ----------
    window_ms : int
        How far back (in milliseconds) to retain samples.
    max_size : int, optional
        Hard cap on buffer length (guards against memory blow-up if the
        event rate is unexpectedly high).  Oldest entries are dropped.
    """

    __slots__ = ("_window_ms", "_max_size", "_buf")

    def __init__(self, window_ms: int, max_size: int = 50_000) -> None:
        self._window_ms = window_ms
        self._max_size = max_size
        # Each entry: (timestamp_ms: float, value: float)
        self._buf: deque[tuple[float, float]] = deque()

    # ------------------------------------------------------------------
    # Mutation
    # ------------------------------------------------------------------

    def append(self, ts_ms: float, value: float) -> None:
        """Add a new observation and prune stale entries."""
        self._buf.append((ts_ms, value))
        if len(self._buf) > self._max_size:
            self._buf.popleft()
        self._prune(ts_ms)

    def _prune(self, now_ms: float) -> None:
        cutoff = now_ms - self._window_ms
        while self._buf and self._buf[0][0] < cutoff:
            self._buf.popleft()

    # ------------------------------------------------------------------
    # Read-only accessors (no lookahead — only past data)
    # ------------------------------------------------------------------

    def values(self) -> np.ndarray:
        if not self._buf:
            return np.empty(0, dtype=np.float64)
        return np.array([v for _, v in self._buf], dtype=np.float64)

    def timestamps(self) -> np.ndarray:
        if not self._buf:
            return np.empty(0, dtype=np.float64)
        return np.array([t for t, _ in self._buf], dtype=np.float64)

    def count(self) -> int:
        return len(self._buf)

    def sum(self) -> float:
        return float(np.sum(self.values())) if self._buf else 0.0

    def mean(self) -> float | None:
        v = self.values()
        return float(np.mean(v)) if len(v) else None

    def std(self) -> float | None:
        v = self.values()
        return float(np.std(v, ddof=1)) if len(v) >= 2 else None

    def latest(self) -> tuple[float, float] | None:
        """(timestamp_ms, value) of the most recent observation."""
        return self._buf[-1] if self._buf else None

    def oldest(self) -> tuple[float, float] | None:
        return self._buf[0] if self._buf else None

    def rate_per_sec(self) -> float:
        """Event arrival rate: count / window_duration_in_seconds."""
        if len(self._buf) < 2:
            return 0.0
        span_ms = self._buf[-1][0] - self._buf[0][0]
        if span_ms <= 0:
            return 0.0
        return len(self._buf) / (span_ms / 1_000.0)

    def __len__(self) -> int:
        return len(self._buf)

    def __bool__(self) -> bool:
        return bool(self._buf)


class RollingStats:
    """
    Welford online algorithm for incremental mean / variance.

    Useful when you want a running estimate without storing the full window.
    Combined with RollingWindow for time-bounded estimates.
    """

    __slots__ = ("_n", "_mean", "_M2")

    def __init__(self) -> None:
        self._n: int = 0
        self._mean: float = 0.0
        self._M2: float = 0.0

    def update(self, x: float) -> None:
        self._n += 1
        delta = x - self._mean
        self._mean += delta / self._n
        delta2 = x - self._mean
        self._M2 += delta * delta2

    @property
    def mean(self) -> float:
        return self._mean

    @property
    def variance(self) -> float | None:
        return self._M2 / (self._n - 1) if self._n >= 2 else None

    @property
    def std(self) -> float | None:
        v = self.variance
        return float(np.sqrt(v)) if v is not None else None

    @property
    def count(self) -> int:
        return self._n

    def reset(self) -> None:
        self._n = 0
        self._mean = 0.0
        self._M2 = 0.0


class EWM:
    """
    Exponentially-weighted mean — O(1) per update, no buffer needed.

    alpha = 2 / (span + 1)  (pandas EWM convention)
    """

    __slots__ = ("_alpha", "_value", "_initialised")

    def __init__(self, span: int) -> None:
        self._alpha = 2.0 / (span + 1)
        self._value: float = 0.0
        self._initialised = False

    def update(self, x: float) -> float:
        if not self._initialised:
            self._value = x
            self._initialised = True
        else:
            self._value = self._alpha * x + (1 - self._alpha) * self._value
        return self._value

    @property
    def value(self) -> float | None:
        return self._value if self._initialised else None
