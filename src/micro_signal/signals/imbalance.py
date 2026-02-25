"""
Order Book Imbalance (OBI)
==========================

    OBI(n) = (V_bid(n) - V_ask(n)) / (V_bid(n) + V_ask(n))

where V_bid(n) and V_ask(n) are the total quoted quantities across the
top n price levels on each side.

Range: [-1, +1]
  +1  → all liquidity on the bid side   (buy pressure)
  -1  → all liquidity on the ask side   (sell pressure)
   0  → balanced book

Academic context
----------------
Cont, Kukanov, Stoikov (2014) — "The Price Impact of Order Book Events"
showed OBI is a leading indicator of short-horizon price changes across
many equity venues.  The signal is especially powerful at the top-of-book
(1-level) but including deeper levels (5, 10) adds a smoother, more
predictive component.

Implementation notes
--------------------
- Computed fresh from each BookSnapshot — O(n_levels) per update.
- No rolling window needed; the snapshot already reflects the current
  state of the book.
- Multi-level OBIs are computed in one pass and stored in `meta`.
"""
from __future__ import annotations

from micro_signal.config import CONFIG
from micro_signal.signals.base import BaseSignal, SignalResult


class OrderBookImbalanceSignal(BaseSignal):
    """
    Emits OBI values at configurable depth levels (default: 1, 5, 10).

    The primary `value` is the 1-level (best bid / best ask) OBI.
    Deeper-level OBIs are stored in `meta`.
    """

    name = "obi"

    def __init__(self) -> None:
        self._levels = CONFIG.signals.obi_levels  # e.g. [1, 5, 10]

    def on_book(self, snap) -> SignalResult | None:
        if not snap.bids or not snap.asks:
            return None

        obis: dict[str, float] = {}
        for n in self._levels:
            v_bid = snap.bid_volume(n)
            v_ask = snap.ask_volume(n)
            total = v_bid + v_ask
            obis[f"obi_{n}"] = (v_bid - v_ask) / total if total > 0 else 0.0

        primary_key = f"obi_{self._levels[0]}"
        return SignalResult(
            name=self.name,
            ts_ms=snap.ts_ms(),
            value=obis[primary_key],
            meta={
                **obis,
                "mid": snap.mid_price,
                "spread": snap.spread,
                "bid_px": snap.best_bid_price,
                "ask_px": snap.best_ask_price,
            },
        )

    def on_trade(self, trade) -> SignalResult | None:
        return None
