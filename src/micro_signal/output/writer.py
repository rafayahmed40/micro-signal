"""
CSV / file output handler.

Writes one row per SignalResult to a CSV file.
Columns: ts_ms, signal_name, value, <all meta keys>.

Because different signals have different meta columns, the CSV
uses a wide format with sparse columns (NaN for absent fields).

Flushing strategy
-----------------
Writes are buffered and flushed every `flush_every` rows to avoid
I/O becoming the bottleneck for the signal loop.
"""
from __future__ import annotations

import csv
import io
import threading
from pathlib import Path

from micro_signal.config import CONFIG
from micro_signal.signals.base import SignalResult

# All known meta fields across all signals — columns are fixed at init
# so the CSV header is consistent throughout the session.
KNOWN_META_FIELDS = [
    # OBI
    "obi_1", "obi_5", "obi_10",
    "mid", "spread", "bid_px", "ask_px",
    # QDR
    "qdr_bid", "qdr_ask",
    "bid_qty_now", "ask_qty_now", "bid_qty_ref", "ask_qty_ref",
    "bid_price_moved", "ask_price_moved",
    # TAI
    "count_hz", "buy_hz", "sell_hz", "buy_vol", "sell_vol", "vol_rate_per_s",
    # WMP
    "wmp", "wmp_deviation", "micro_price", "micro_price_ewm",
    # OFI
    "raw_ofi", "cumulative_ofi", "delta_bid", "delta_ask", "n_updates",
    # Regime
    "regime", "realised_vol", "trade_hz",
    "fast_vol", "fast_rate", "fast_spread", "fast_votes", "slow_votes",
]

HEADER = ["ts_ms", "signal", "value"] + KNOWN_META_FIELDS


class CsvWriter:
    """
    Writes signal output to a CSV file.

    Thread-safe: the pipeline calls `handler()` from the event loop;
    flushes happen inline (fast) so no separate thread is needed.
    """

    def __init__(self, path: str | None = None) -> None:
        self._path = Path(path or CONFIG.output.csv_path or "signals.csv")
        self._flush_every = CONFIG.output.csv_flush_every
        self._buf: list[list] = []
        self._row_count = 0
        self._lock = threading.Lock()
        self._file: io.TextIOWrapper | None = None
        self._writer: csv.writer | None = None
        self._open()

    def _open(self) -> None:
        self._file = open(self._path, "w", newline="", buffering=1)
        self._writer = csv.writer(self._file)
        self._writer.writerow(HEADER)

    def handler(self, result: SignalResult) -> None:
        row = [result.ts_ms, result.name, result.value]
        for field in KNOWN_META_FIELDS:
            row.append(result.meta.get(field, ""))
        with self._lock:
            self._buf.append(row)
            self._row_count += 1
            if len(self._buf) >= self._flush_every:
                self._flush()

    def _flush(self) -> None:
        if self._writer and self._buf:
            self._writer.writerows(self._buf)
            self._buf.clear()

    def close(self) -> None:
        with self._lock:
            self._flush()
            if self._file:
                self._file.close()

    @property
    def row_count(self) -> int:
        return self._row_count

    @property
    def path(self) -> Path:
        return self._path
