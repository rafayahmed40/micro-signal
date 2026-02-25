"""
Signal Pipeline
===============

The pipeline is the glue between the feed and the signal generators.

Architecture
------------

    Feed (WebSocket)
      │
      ├─ book_queue ──► SignalPipeline._book_loop()
      │                    └── for each signal: signal.on_book(snap)
      │                    └── emit SignalResult → output handlers
      │
      └─ trade_queue ─► SignalPipeline._trade_loop()
                           └── for each signal: signal.on_trade(event)
                           └── emit SignalResult → output handlers

Both loops run concurrently in asyncio.  No threading needed.

Latency budget
--------------
Each signal generator must complete in < 100 µs (well within the 100 ms
depth-update cadence).  The pipeline measures and logs p99 compute latency.
"""
from __future__ import annotations

import asyncio
import logging
import time
from collections import deque
from typing import Callable

from micro_signal.signals.base import BaseSignal, SignalResult

log = logging.getLogger(__name__)

OutputHandler = Callable[[SignalResult], None]


class LatencyTracker:
    """Tracks p50/p99 compute latency for a named operation."""

    __slots__ = ("name", "_samples")

    def __init__(self, name: str, max_samples: int = 1_000) -> None:
        self.name = name
        self._samples: deque[float] = deque(maxlen=max_samples)

    def record(self, elapsed_ns: float) -> None:
        self._samples.append(elapsed_ns / 1_000.0)   # store in µs

    def summary(self) -> dict[str, float]:
        if not self._samples:
            return {}
        import numpy as np
        arr = list(self._samples)
        return {
            "p50_us": float(np.percentile(arr, 50)),
            "p99_us": float(np.percentile(arr, 99)),
            "max_us": float(max(arr)),
            "n": len(arr),
        }


class SignalPipeline:
    """
    Runs all signal generators concurrently against live book + trade feeds.

    Parameters
    ----------
    signals       : list of BaseSignal instances
    output_handlers : list of callables that receive SignalResult
    """

    def __init__(
        self,
        signals: list[BaseSignal],
        output_handlers: list[OutputHandler] | None = None,
    ) -> None:
        self._signals = signals
        self._handlers = output_handlers or []
        self._book_q: asyncio.Queue | None = None
        self._trade_q: asyncio.Queue | None = None
        self._latency = LatencyTracker("pipeline")
        self._result_count = 0

    def attach_queues(
        self,
        book_queue: asyncio.Queue,
        trade_queue: asyncio.Queue,
    ) -> None:
        self._book_q = book_queue
        self._trade_q = trade_queue

    def add_handler(self, handler: OutputHandler) -> None:
        self._handlers.append(handler)

    async def run(self) -> None:
        """Run book + trade loops until cancelled."""
        if self._book_q is None or self._trade_q is None:
            raise RuntimeError("Queues not attached — call attach_queues() first")

        await asyncio.gather(
            self._book_loop(),
            self._trade_loop(),
        )

    # ------------------------------------------------------------------
    # Internal loops
    # ------------------------------------------------------------------

    async def _book_loop(self) -> None:
        while True:
            snap = await self._book_q.get()
            t0 = time.perf_counter_ns()
            for sig in self._signals:
                try:
                    result = sig.on_book(snap)
                    if result is not None:
                        self._emit(result)
                except Exception as exc:
                    log.warning("Signal %s raised on_book: %s", sig.name, exc, exc_info=True)
            elapsed = time.perf_counter_ns() - t0
            self._latency.record(elapsed)
            self._book_q.task_done()

    async def _trade_loop(self) -> None:
        while True:
            trade = await self._trade_q.get()
            for sig in self._signals:
                try:
                    result = sig.on_trade(trade)
                    if result is not None:
                        self._emit(result)
                except Exception as exc:
                    log.warning("Signal %s raised on_trade: %s", sig.name, exc, exc_info=True)
            self._trade_q.task_done()

    def _emit(self, result: SignalResult) -> None:
        self._result_count += 1
        for handler in self._handlers:
            try:
                handler(result)
            except Exception as exc:
                log.warning("Output handler raised: %s", exc, exc_info=True)

    @property
    def latency_summary(self) -> dict:
        return self._latency.summary()

    @property
    def result_count(self) -> int:
        return self._result_count
