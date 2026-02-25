"""
Abstract base feed — defines the contract all exchange connectors must satisfy.

A feed delivers two categories of events to the signal engine:
  1. OrderBook snapshots (after each incremental depth update)
  2. TradeEvents (every time a transaction clears)

Both are pushed via asyncio.Queue so the signal engine can process them
at its own pace without blocking the I/O loop.
"""
from __future__ import annotations

import asyncio
from abc import ABC, abstractmethod
from dataclasses import dataclass
from typing import Literal


@dataclass(frozen=True, slots=True)
class TradeEvent:
    """A single aggressor-side trade."""

    symbol: str
    ts_ns: int              # exchange timestamp (nanoseconds)
    price: float
    qty: float
    side: Literal["BUY", "SELL"]   # aggressor side
    trade_id: int


class BaseFeed(ABC):
    """
    Abstract exchange feed.

    Concrete implementations connect to a live exchange via WebSocket,
    maintain a local order book, and push events into two queues.

    Parameters
    ----------
    book_queue   : receives BookSnapshot objects after each update
    trade_queue  : receives TradeEvent objects
    """

    def __init__(
        self,
        book_queue: asyncio.Queue,
        trade_queue: asyncio.Queue,
    ) -> None:
        self._book_q = book_queue
        self._trade_q = trade_queue
        self._running = False

    @abstractmethod
    async def connect(self) -> None:
        """Establish WebSocket connection(s) and start streaming."""

    @abstractmethod
    async def disconnect(self) -> None:
        """Gracefully close connections."""

    async def run(self) -> None:
        """Entry-point — call this from the event loop."""
        self._running = True
        try:
            await self.connect()
        finally:
            self._running = False
            await self.disconnect()
