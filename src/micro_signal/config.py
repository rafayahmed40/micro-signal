"""
Runtime configuration — loaded once at startup.

All tunables live here so nothing is scattered through the codebase.
"""
from __future__ import annotations

import os
from dataclasses import dataclass, field
from typing import Literal

from dotenv import load_dotenv

load_dotenv()


@dataclass
class FeedConfig:
    """WebSocket feed parameters."""

    exchange: Literal["binance", "coinbase"] = "binance"
    symbol: str = "btcusdt"
    depth_levels: int = 20          # levels to maintain in book (each side)
    depth_update_speed_ms: int = 100 # Binance supports 100ms or 1000ms

    @property
    def binance_ws_base(self) -> str:
        return "wss://stream.binance.com:9443/stream"

    @property
    def binance_depth_stream(self) -> str:
        return f"{self.symbol}@depth@{self.depth_update_speed_ms}ms"

    @property
    def binance_trade_stream(self) -> str:
        return f"{self.symbol}@trade"

    @property
    def binance_rest_snapshot(self) -> str:
        sym = self.symbol.upper()
        return f"https://api.binance.com/api/v3/depth?symbol={sym}&limit={self.depth_levels}"


@dataclass
class SignalConfig:
    """Signal computation parameters."""

    # Order Book Imbalance
    obi_levels: list[int] = field(default_factory=lambda: [1, 5, 10])

    # Queue Depletion
    qdr_window_ms: int = 500        # look-back window for depletion rate

    # Trade Arrival Intensity
    tai_window_ms: int = 1_000      # rolling window for trade counts
    tai_buckets: int = 10           # sub-buckets for finer resolution

    # Weighted Mid Price
    wmp_levels: int = 5             # levels to use for weighted mid

    # Flow Imbalance
    flow_window_ms: int = 2_000     # net signed flow window

    # Regime Detection
    regime_vol_window: int = 50     # samples for realised-vol estimate
    regime_fast_vol_threshold: float = 0.0003   # 3 bps per sample → fast market
    regime_trade_hz_threshold: float = 5.0      # trades/sec → fast market


@dataclass
class OutputConfig:
    """Where / how to emit signals."""

    console: bool = True
    csv_path: str | None = os.getenv("SIGNAL_CSV_PATH")   # e.g. "signals.csv"
    csv_flush_every: int = 100       # rows between flushes
    console_refresh_hz: float = 5.0  # Rich live-table refresh rate


@dataclass
class AppConfig:
    feed: FeedConfig = field(default_factory=FeedConfig)
    signals: SignalConfig = field(default_factory=SignalConfig)
    output: OutputConfig = field(default_factory=OutputConfig)


# Singleton used throughout the app
CONFIG = AppConfig()
