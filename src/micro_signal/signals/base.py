"""
Base classes for all signal generators.

Every signal:
  - Receives a BookSnapshot or TradeEvent
  - Returns a SignalResult (or None if not enough data yet)
  - Must NOT block — all computation is synchronous and fast
  - Must NOT look ahead — only data up to and including ts_ns is used
"""
from __future__ import annotations

from abc import ABC, abstractmethod
from dataclasses import dataclass, field
from typing import Any


@dataclass(frozen=True, slots=True)
class SignalResult:
    """Immutable result emitted by a signal generator."""

    name: str
    ts_ms: float               # milliseconds since epoch
    value: float               # primary signal value
    meta: dict[str, Any] = field(default_factory=dict)  # auxiliary fields


class BaseSignal(ABC):
    """Abstract signal generator."""

    name: str = "base"

    @abstractmethod
    def on_book(self, snap) -> SignalResult | None:
        """Called on every BookSnapshot update."""

    def on_trade(self, trade) -> SignalResult | None:
        """Called on every TradeEvent.  Override if the signal uses trades."""
        return None
