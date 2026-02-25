"""
Immutable snapshot of an order book state.

Passed to signal generators so they always operate on a consistent view —
signals never mutate the book directly.
"""
from __future__ import annotations

from dataclasses import dataclass
from typing import TYPE_CHECKING

if TYPE_CHECKING:
    from micro_signal.orderbook.book import PriceLevel


@dataclass(frozen=True, slots=True)
class BookSnapshot:
    symbol: str
    ts_ns: int                        # nanosecond epoch of this snapshot
    bids: list["PriceLevel"]          # descending by price
    asks: list["PriceLevel"]          # ascending by price
    last_update_id: int

    # ------------------------------------------------------------------
    # Convenience accessors
    # ------------------------------------------------------------------

    @property
    def best_bid_price(self) -> float | None:
        return self.bids[0].price if self.bids else None

    @property
    def best_ask_price(self) -> float | None:
        return self.asks[0].price if self.asks else None

    @property
    def best_bid_qty(self) -> float | None:
        return self.bids[0].qty if self.bids else None

    @property
    def best_ask_qty(self) -> float | None:
        return self.asks[0].qty if self.asks else None

    @property
    def mid_price(self) -> float | None:
        bb = self.best_bid_price
        ba = self.best_ask_price
        if bb is None or ba is None:
            return None
        return (bb + ba) / 2.0

    @property
    def spread(self) -> float | None:
        bb = self.best_bid_price
        ba = self.best_ask_price
        if bb is None or ba is None:
            return None
        return ba - bb

    def bid_volume(self, levels: int) -> float:
        return sum(lvl.qty for lvl in self.bids[:levels])

    def ask_volume(self, levels: int) -> float:
        return sum(lvl.qty for lvl in self.asks[:levels])

    def ts_ms(self) -> float:
        return self.ts_ns / 1e6
