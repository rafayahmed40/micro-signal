"""
Queue Depletion Rate (QDR)
==========================

Tracks how fast the best-bid and best-ask queues are being depleted
over a rolling time window.

    QDR_bid = (Q_bid_prev - Q_bid_now) / Q_bid_prev   ∈ (-∞, 1]
    QDR_ask = (Q_ask_prev - Q_ask_now) / Q_ask_prev

Positive QDR → queue shrinking (orders being executed or cancelled).
Negative QDR → queue growing (new passive orders arriving).

Why it matters
--------------
A rapidly depleting best-ask queue indicates aggressive buying — the
resting ask liquidity is being consumed.  If it empties, the ask price
will print higher.  This is one of the earliest signals of a pending
price move (before the price actually changes).

Microstructure intuition
------------------------
The queue depletion rate is related to the "queue position" problem in
HFT — a maker who sees their queue shrinking knows execution is imminent
and can update their quote or hedge.

Implementation
--------------
We store (ts_ms, best_bid_qty, best_ask_qty, best_bid_price, best_ask_price)
in a rolling deque.  Each new snapshot is compared to the oldest entry
within the look-back window to compute the rate.

Price-level detection: if the best bid/ask *price* changed between two
snapshots, the QDR reflects a price move, not queue depletion.  We track
this separately as `price_moved`.
"""
from __future__ import annotations

from collections import deque

from micro_signal.config import CONFIG
from micro_signal.signals.base import BaseSignal, SignalResult


class _Entry:
    __slots__ = ("ts_ms", "bid_qty", "ask_qty", "bid_px", "ask_px")

    def __init__(self, ts_ms: float, bid_qty: float, ask_qty: float,
                 bid_px: float, ask_px: float) -> None:
        self.ts_ms = ts_ms
        self.bid_qty = bid_qty
        self.ask_qty = ask_qty
        self.bid_px = bid_px
        self.ask_px = ask_px


class QueueDepletionSignal(BaseSignal):
    """
    Emits bid/ask queue depletion rates over a configurable look-back window.

    Primary `value` = net depletion pressure = QDR_ask - QDR_bid
      (positive → ask being consumed faster → buy pressure)
    """

    name = "qdr"

    def __init__(self) -> None:
        self._window_ms = CONFIG.signals.qdr_window_ms
        self._history: deque[_Entry] = deque()

    def on_book(self, snap) -> SignalResult | None:
        if snap.best_bid_qty is None or snap.best_ask_qty is None:
            return None

        ts = snap.ts_ms()
        entry = _Entry(
            ts_ms=ts,
            bid_qty=snap.best_bid_qty,
            ask_qty=snap.best_ask_qty,
            bid_px=snap.best_bid_price,
            ask_px=snap.best_ask_price,
        )
        self._history.append(entry)

        # Prune entries outside the window
        cutoff = ts - self._window_ms
        while self._history and self._history[0].ts_ms < cutoff:
            self._history.popleft()

        if len(self._history) < 2:
            return None

        ref = self._history[0]   # oldest entry in window

        # Bid depletion (positive = shrinking)
        qdr_bid = 0.0
        bid_price_moved = ref.bid_px != entry.bid_px
        if ref.bid_qty > 0 and not bid_price_moved:
            qdr_bid = (ref.bid_qty - entry.bid_qty) / ref.bid_qty

        # Ask depletion (positive = shrinking)
        qdr_ask = 0.0
        ask_price_moved = ref.ask_px != entry.ask_px
        if ref.ask_qty > 0 and not ask_price_moved:
            qdr_ask = (ref.ask_qty - entry.ask_qty) / ref.ask_qty

        net = qdr_ask - qdr_bid  # + → ask side under pressure

        return SignalResult(
            name=self.name,
            ts_ms=ts,
            value=net,
            meta={
                "qdr_bid": qdr_bid,
                "qdr_ask": qdr_ask,
                "bid_qty_now": entry.bid_qty,
                "ask_qty_now": entry.ask_qty,
                "bid_qty_ref": ref.bid_qty,
                "ask_qty_ref": ref.ask_qty,
                "bid_price_moved": bid_price_moved,
                "ask_price_moved": ask_price_moved,
                "window_ms": self._window_ms,
            },
        )

    def on_trade(self, trade) -> SignalResult | None:
        return None
