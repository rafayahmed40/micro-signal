"""
Trade Arrival Intensity (TAI)
==============================

Measures the rate of trade arrivals over a rolling time window.

Core metrics
------------
  count_hz      : trades per second in the window
  buy_hz        : buy-side aggressor trades per second
  sell_hz       : sell-side aggressor trades per second
  volume_rate   : total traded quantity per second
  buy_vol_rate  : buy-side volume per second
  sell_vol_rate : sell-side volume per second
  flow_imb      : (buy_vol - sell_vol) / (buy_vol + sell_vol) — directional flow

Theoretical foundation
----------------------
Trade intensity is related to the Hawkes process model of trade arrivals
(Hawkes, 1971; Bacry et al., 2015).  High self-exciting arrival rates
signal trending, while mean-reverting rates signal range-bound markets.

The net signed volume (flow_imb) is the core of the "order flow imbalance"
literature (Cont & Kukanov, 2013; Easley et al. VPIN).

Lookahead note
--------------
At time t, we only use trades with ts_ms < t.  The `on_trade` method
appends to the buffer; `on_book` reads the buffer for the current window.
This ordering matches real-time streaming (trades arrive before the next
depth update that reflects them).
"""
from __future__ import annotations

from micro_signal.config import CONFIG
from micro_signal.engine.rolling import RollingWindow
from micro_signal.signals.base import BaseSignal, SignalResult


class TradeIntensitySignal(BaseSignal):
    """
    Trade-driven signal: arrival intensity + net directional flow.

    Primary `value` = net signed flow imbalance in [-1, +1].
    """

    name = "tai"

    def __init__(self) -> None:
        cfg = CONFIG.signals
        self._window_ms = cfg.tai_window_ms
        # Store 1.0 for buys, -1.0 for sells (signed volume approach)
        self._buy_count = RollingWindow(cfg.tai_window_ms)
        self._sell_count = RollingWindow(cfg.tai_window_ms)
        self._buy_vol = RollingWindow(cfg.tai_window_ms)
        self._sell_vol = RollingWindow(cfg.tai_window_ms)

    def on_trade(self, trade) -> SignalResult | None:
        ts = trade.ts_ns / 1e6   # ns → ms
        if trade.side == "BUY":
            self._buy_count.append(ts, 1.0)
            self._buy_vol.append(ts, trade.qty)
        else:
            self._sell_count.append(ts, 1.0)
            self._sell_vol.append(ts, trade.qty)
        return None   # trade events alone don't emit — wait for book update

    def on_book(self, snap) -> SignalResult | None:
        ts = snap.ts_ms()

        # Force window prune at book-update time
        self._buy_count.append(ts, 0.0)
        self._sell_count.append(ts, 0.0)
        self._buy_vol.append(ts, 0.0)
        self._sell_vol.append(ts, 0.0)

        buy_n = max(0, self._buy_count.count() - 1)   # subtract sentinel
        sell_n = max(0, self._sell_count.count() - 1)
        buy_v = max(0.0, self._buy_vol.sum())
        sell_v = max(0.0, self._sell_vol.sum())

        window_s = self._window_ms / 1_000.0
        count_hz = (buy_n + sell_n) / window_s
        buy_hz = buy_n / window_s
        sell_hz = sell_n / window_s
        vol_rate = (buy_v + sell_v) / window_s

        total_vol = buy_v + sell_v
        flow_imb = (buy_v - sell_v) / total_vol if total_vol > 0 else 0.0

        return SignalResult(
            name=self.name,
            ts_ms=ts,
            value=flow_imb,
            meta={
                "count_hz": count_hz,
                "buy_hz": buy_hz,
                "sell_hz": sell_hz,
                "buy_vol": buy_v,
                "sell_vol": sell_v,
                "vol_rate_per_s": vol_rate,
                "window_ms": self._window_ms,
            },
        )
