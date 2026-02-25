"""
Weighted Mid Price (WMP) & Micro-Price
=======================================

Simple mid price
----------------
    mid = (best_bid + best_ask) / 2

This is biased toward whichever side has less liquidity.  If the ask has
a thin queue and the bid is thick, the "fair" price is actually closer to
the ask.

Weighted mid price (Stoikov, 2018)
-----------------------------------
    WMP = (P_ask × V_bid + P_bid × V_ask) / (V_bid + V_ask)

Weights each price by the *opposite* side's volume.  Thin ask → high
weight on ask price → WMP pulls toward ask.

Micro-price (multi-level extension)
--------------------------------------
Using the top N levels to compute volume-weighted pressure:

    pressure = sum_n( V_bid(n) / (V_bid(n) + V_ask(n)) × (P_ask(n) - P_bid(n)) )

This signal is commonly used in electronic market making as a "fair value"
estimate that leads the raw mid price.

Signals emitted
---------------
  value        : WMP (1-level weighted mid)
  micro_price  : N-level micro-price (more robust)
  mid_price    : simple mid for comparison
  wmp_deviation: WMP - mid_price (the "tilt")
"""
from __future__ import annotations

from micro_signal.config import CONFIG
from micro_signal.engine.rolling import EWM
from micro_signal.signals.base import BaseSignal, SignalResult


class WeightedMidSignal(BaseSignal):
    """
    Computes WMP (1-level) and micro-price (N-level).

    Primary `value` = wmp_deviation = WMP - simple_mid.
    This deviation captures which side the book is tilting toward.
    """

    name = "wmp"

    def __init__(self) -> None:
        self._levels = CONFIG.signals.wmp_levels
        self._ewm = EWM(span=20)   # smoothed micro-price for regime use

    def on_book(self, snap) -> SignalResult | None:
        if not snap.bids or not snap.asks:
            return None

        bid_px = snap.best_bid_price
        ask_px = snap.best_ask_price
        bid_qty = snap.best_bid_qty
        ask_qty = snap.best_ask_qty
        mid = snap.mid_price

        if any(v is None for v in (bid_px, ask_px, bid_qty, ask_qty, mid)):
            return None

        total = bid_qty + ask_qty
        wmp = (ask_px * bid_qty + bid_px * ask_qty) / total if total > 0 else mid
        wmp_dev = wmp - mid

        # Multi-level micro-price
        micro = self._compute_micro_price(snap)
        self._ewm.update(micro)

        return SignalResult(
            name=self.name,
            ts_ms=snap.ts_ms(),
            value=wmp_dev,
            meta={
                "wmp": wmp,
                "mid": mid,
                "wmp_deviation": wmp_dev,
                "micro_price": micro,
                "micro_price_ewm": self._ewm.value,
                "spread": snap.spread,
            },
        )

    def _compute_micro_price(self, snap) -> float:
        """
        Multi-level micro-price:

            P_micro = Σ_n [ P_bid(n) × (V_ask(n) / (V_bid(n) + V_ask(n)))
                          + P_ask(n) × (V_bid(n) / (V_bid(n) + V_ask(n))) ]
                    / N_valid

        This is equivalent to a volume-weighted interpolation between bid
        and ask at each level.
        """
        n = min(self._levels, len(snap.bids), len(snap.asks))
        if n == 0:
            return snap.mid_price or 0.0

        total_micro = 0.0
        for i in range(n):
            b = snap.bids[i]
            a = snap.asks[i]
            denom = b.qty + a.qty
            if denom <= 0:
                continue
            bid_weight = b.qty / denom   # weight on ask price
            ask_weight = a.qty / denom   # weight on bid price
            total_micro += a.price * bid_weight + b.price * ask_weight

        return total_micro / n

    def on_trade(self, trade) -> SignalResult | None:
        return None
