"""
Market Regime Detection
========================

Classifies the market into FAST or SLOW regime in real time using two
independent indicators, then combines them with a simple majority vote.

Indicators used
---------------
1. Realised volatility (mid-price returns over a rolling window)
   - High vol → FAST
   - Low vol  → SLOW

2. Trade arrival rate (trades per second)
   - High rate → FAST
   - Low rate  → SLOW

3. Spread regime
   - Wide spread relative to recent average → SLOW (low liquidity)
   - Tight spread → FAST (active, competitive market)

Regime enum
-----------
    FAST  — trending / high-volatility / news-driven
    SLOW  — range-bound / low-activity / mean-reverting

Practical use
-------------
Many alpha signals perform differently across regimes.  For example:
  - OBI is more predictive in SLOW regimes (price moves are larger
    relative to noise) but decays faster in FAST regimes.
  - QDR is more informative in FAST regimes (queues drain quickly before
    price moves).

The regime label is emitted as a separate signal so downstream consumers
can gate or weight other signals by regime.
"""
from __future__ import annotations

from enum import Enum

import numpy as np

from micro_signal.config import CONFIG
from micro_signal.engine.rolling import RollingWindow
from micro_signal.signals.base import BaseSignal, SignalResult


class MarketRegime(Enum):
    FAST = "FAST"
    SLOW = "SLOW"
    UNKNOWN = "UNKNOWN"


class RegimeSignal(BaseSignal):
    """
    Real-time market regime classifier.

    Primary `value`:
      +1.0 → FAST market
      -1.0 → SLOW market
       0.0 → UNKNOWN (insufficient data)
    """

    name = "regime"

    def __init__(self) -> None:
        cfg = CONFIG.signals
        self._vol_window = cfg.regime_vol_window
        self._fast_vol_threshold = cfg.regime_fast_vol_threshold
        self._trade_hz_threshold = cfg.regime_trade_hz_threshold

        window_ms = 5_000   # 5 s look-back for regime classification
        self._mid_returns = RollingWindow(window_ms, max_size=500)
        self._trade_arrivals = RollingWindow(window_ms, max_size=10_000)
        self._spreads = RollingWindow(window_ms, max_size=500)

        self._last_mid: float | None = None
        self._regime: MarketRegime = MarketRegime.UNKNOWN

    def on_trade(self, trade) -> SignalResult | None:
        ts = trade.ts_ns / 1e6
        self._trade_arrivals.append(ts, 1.0)
        return None

    def on_book(self, snap) -> SignalResult | None:
        ts = snap.ts_ms()

        mid = snap.mid_price
        if mid is not None:
            if self._last_mid is not None:
                ret = (mid - self._last_mid) / self._last_mid
                self._mid_returns.append(ts, ret)
            self._last_mid = mid

        if snap.spread is not None:
            self._spreads.append(ts, snap.spread)

        if len(self._mid_returns) < 5:
            return SignalResult(
                name=self.name,
                ts_ms=ts,
                value=0.0,
                meta={"regime": MarketRegime.UNKNOWN.value, "votes": {}},
            )

        # --- Volatility vote ---
        rv = self._realised_vol()
        vol_fast = rv > self._fast_vol_threshold if rv is not None else None

        # --- Trade rate vote ---
        trade_hz = self._trade_arrivals.rate_per_sec()
        rate_fast = trade_hz > self._trade_hz_threshold

        # --- Spread vote (tight spread = FAST, wide = SLOW) ---
        spread_fast = self._spread_regime()

        votes = {v: w for v, w in [
            ("vol", vol_fast),
            ("rate", rate_fast),
            ("spread", spread_fast),
        ] if v is not None}

        fast_count = sum(1 for v in votes.values() if v is True)
        slow_count = sum(1 for v in votes.values() if v is False)

        if fast_count > slow_count:
            regime = MarketRegime.FAST
        elif slow_count > fast_count:
            regime = MarketRegime.SLOW
        else:
            regime = self._regime  # tie → keep previous

        self._regime = regime
        value = 1.0 if regime == MarketRegime.FAST else -1.0 if regime == MarketRegime.SLOW else 0.0

        return SignalResult(
            name=self.name,
            ts_ms=ts,
            value=value,
            meta={
                "regime": regime.value,
                "realised_vol": rv,
                "trade_hz": trade_hz,
                "fast_vol": vol_fast,
                "fast_rate": rate_fast,
                "fast_spread": spread_fast,
                "fast_votes": fast_count,
                "slow_votes": slow_count,
            },
        )

    def _realised_vol(self) -> float | None:
        v = self._mid_returns.values()
        if len(v) < 2:
            return None
        return float(np.std(v, ddof=1))

    def _spread_regime(self) -> bool | None:
        """True if current spread is below median → tight → FAST."""
        v = self._spreads.values()
        if len(v) < 3:
            return None
        current = v[-1]
        median = float(np.median(v))
        return bool(current < median)
