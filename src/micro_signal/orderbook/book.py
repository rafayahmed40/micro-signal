"""
Level-2 Order Book with O(log n) price-level updates.

Design notes
------------
- Uses SortedDict from sortedcontainers so best-bid / best-ask lookups
  are O(log n) rather than O(n sort).
- Prices stored as floats; quantities stored as floats.
  (Production would use Decimal or int-scaled integers to avoid fp drift.)
- Thread-safety: all mutations happen inside the asyncio event loop; no
  explicit locking needed for single-threaded async code.
"""
from __future__ import annotations

from dataclasses import dataclass, field
from enum import Enum
from time import time_ns
from typing import Iterator

from sortedcontainers import SortedDict

from micro_signal.orderbook.snapshot import BookSnapshot


class Side(Enum):
    BID = "bid"
    ASK = "ask"


@dataclass
class PriceLevel:
    price: float
    qty: float


class HalfBook:
    """One side of the order book (bids or asks)."""

    def __init__(self, side: Side) -> None:
        self._side = side
        # For bids: descending (negate key). For asks: ascending.
        self._levels: SortedDict[float, float] = SortedDict()
        self._sign = -1 if side == Side.BID else 1

    def _key(self, price: float) -> float:
        return self._sign * price

    def update(self, price: float, qty: float) -> None:
        """Insert or update a price level.  qty == 0 → remove."""
        k = self._key(price)
        if qty == 0.0:
            self._levels.pop(k, None)
        else:
            self._levels[k] = qty

    def clear(self) -> None:
        self._levels.clear()

    def best(self) -> PriceLevel | None:
        if not self._levels:
            return None
        k, q = self._levels.peekitem(0)
        return PriceLevel(price=self._sign * k, qty=q)

    def top_n(self, n: int) -> list[PriceLevel]:
        items = self._levels.items()
        result = []
        for k, q in list(items)[:n]:
            result.append(PriceLevel(price=self._sign * k, qty=q))
        return result

    def total_qty(self, n: int) -> float:
        return sum(q for _, q in list(self._levels.items())[:n])

    def __len__(self) -> int:
        return len(self._levels)

    def __iter__(self) -> Iterator[PriceLevel]:
        for k, q in self._levels.items():
            yield PriceLevel(price=self._sign * k, qty=q)


class OrderBook:
    """
    Full limit-order book combining bids + asks.

    Usage
    -----
    book = OrderBook("BTCUSDT")
    book.apply_snapshot(bids, asks)        # list[list[str, str]]
    book.apply_update(bids_delta, asks_delta, last_update_id)
    snap = book.snapshot()
    """

    def __init__(self, symbol: str) -> None:
        self.symbol = symbol
        self.bids = HalfBook(Side.BID)
        self.asks = HalfBook(Side.ASK)
        self.last_update_id: int = 0
        self._update_count: int = 0
        self._ts_ns: int = 0           # nanosecond timestamp of last update

    # ------------------------------------------------------------------
    # Mutation helpers
    # ------------------------------------------------------------------

    def apply_snapshot(
        self,
        bids: list[list[str]],
        asks: list[list[str]],
        last_update_id: int,
    ) -> None:
        """Initialise book from REST snapshot."""
        self.bids.clear()
        self.asks.clear()
        for price_s, qty_s in bids:
            self.bids.update(float(price_s), float(qty_s))
        for price_s, qty_s in asks:
            self.asks.update(float(price_s), float(qty_s))
        self.last_update_id = last_update_id
        self._ts_ns = time_ns()

    def apply_update(
        self,
        bids: list[list[str]],
        asks: list[list[str]],
        final_update_id: int,
    ) -> None:
        """Apply an incremental depth update."""
        for price_s, qty_s in bids:
            self.bids.update(float(price_s), float(qty_s))
        for price_s, qty_s in asks:
            self.asks.update(float(price_s), float(qty_s))
        self.last_update_id = final_update_id
        self._update_count += 1
        self._ts_ns = time_ns()

    # ------------------------------------------------------------------
    # Read-only helpers
    # ------------------------------------------------------------------

    @property
    def best_bid(self) -> PriceLevel | None:
        return self.bids.best()

    @property
    def best_ask(self) -> PriceLevel | None:
        return self.asks.best()

    @property
    def mid_price(self) -> float | None:
        bb = self.best_bid
        ba = self.best_ask
        if bb is None or ba is None:
            return None
        return (bb.price + ba.price) / 2.0

    @property
    def spread(self) -> float | None:
        bb = self.best_bid
        ba = self.best_ask
        if bb is None or ba is None:
            return None
        return ba.price - bb.price

    def snapshot(self, depth: int = 10) -> BookSnapshot:
        """Return an immutable view suitable for signal computation."""
        return BookSnapshot(
            symbol=self.symbol,
            ts_ns=self._ts_ns,
            bids=self.bids.top_n(depth),
            asks=self.asks.top_n(depth),
            last_update_id=self.last_update_id,
        )

    def is_crossed(self) -> bool:
        bb = self.best_bid
        ba = self.best_ask
        if bb is None or ba is None:
            return False
        return bb.price >= ba.price
