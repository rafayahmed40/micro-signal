"""
Rolling Order Flow Imbalance (OFI)
====================================

Order Flow Imbalance tracks the net change in the book's
quoted depth at the best bid and ask between consecutive updates.

    OFI = ΔV_bid - ΔV_ask

where ΔV_bid and ΔV_ask are the signed changes in best-level volume:

    ΔV_bid:
      If bid price rose    → +new_bid_qty   (new level, full qty)
      If bid price same    → new_bid_qty - prev_bid_qty (net change)
      If bid price fell    → -prev_bid_qty  (old level disappeared)

    ΔV_ask: symmetric (but sign flipped — ask quantity is on the other side)

Literature
----------
Cont, Kukanov, Stoikov (2014) showed OFI has very high R² for explaining
short-horizon price impact.  Rolling cumulative OFI over ~1–5 s is
particularly predictive.

This is different from TradeIntensitySignal (which tracks *executed* flow).
OFI tracks *passive* order arrivals and cancellations as seen in the book.
"""
from __future__ import annotations

from micro_signal.config import CONFIG
from micro_signal.engine.rolling import RollingWindow
from micro_signal.signals.base import BaseSignal, SignalResult


class FlowImbalanceSignal(BaseSignal):
    """
    Computes rolling cumulative OFI from book updates.

    Primary `value` = normalised rolling OFI in [-1, +1].
    """

    name = "ofi"

    def __init__(self) -> None:
        self._window_ms = CONFIG.signals.flow_window_ms
        self._ofi_window = RollingWindow(self._window_ms)

        # Previous best level state
        self._prev_bid_px: float | None = None
        self._prev_bid_qty: float | None = None
        self._prev_ask_px: float | None = None
        self._prev_ask_qty: float | None = None

    def on_book(self, snap) -> SignalResult | None:
        ts = snap.ts_ms()

        bid_px = snap.best_bid_price
        bid_qty = snap.best_bid_qty
        ask_px = snap.best_ask_price
        ask_qty = snap.best_ask_qty

        if any(v is None for v in (bid_px, bid_qty, ask_px, ask_qty)):
            return None

        # Compute OFI increments
        delta_bid = self._bid_delta(bid_px, bid_qty)
        delta_ask = self._ask_delta(ask_px, ask_qty)
        ofi = delta_bid - delta_ask

        # Store state for next update
        self._prev_bid_px = bid_px
        self._prev_bid_qty = bid_qty
        self._prev_ask_px = ask_px
        self._prev_ask_qty = ask_qty

        self._ofi_window.append(ts, ofi)

        # Normalise cumulative OFI by total volume in window
        cumulative_ofi = self._ofi_window.sum()
        avg_qty = (snap.bid_volume(1) + snap.ask_volume(1)) / 2.0
        norm_ofi = cumulative_ofi / avg_qty if avg_qty > 0 else 0.0
        # Clamp to [-1, 1]
        norm_ofi = max(-1.0, min(1.0, norm_ofi))

        return SignalResult(
            name=self.name,
            ts_ms=ts,
            value=norm_ofi,
            meta={
                "raw_ofi": ofi,
                "cumulative_ofi": cumulative_ofi,
                "delta_bid": delta_bid,
                "delta_ask": delta_ask,
                "window_ms": self._window_ms,
                "n_updates": self._ofi_window.count(),
            },
        )

    def _bid_delta(self, new_px: float, new_qty: float) -> float:
        if self._prev_bid_px is None:
            return new_qty
        if new_px > self._prev_bid_px:
            return new_qty
        elif new_px == self._prev_bid_px:
            return new_qty - self._prev_bid_qty
        else:
            return -self._prev_bid_qty

    def _ask_delta(self, new_px: float, new_qty: float) -> float:
        if self._prev_ask_px is None:
            return -new_qty
        if new_px < self._prev_ask_px:
            return -new_qty
        elif new_px == self._prev_ask_px:
            return -(new_qty - self._prev_ask_qty)
        else:
            return self._prev_ask_qty

    def on_trade(self, trade) -> SignalResult | None:
        return None
