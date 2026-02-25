"""
Rich-powered live console output.

Displays all signal values in a continuously updating table.
Signals are grouped by name; each row shows the latest value
plus key metadata fields.

Layout (example)
----------------
╭─────────────────────────────────────────────────────────────────╮
│               Microstructure Signal Monitor — BTCUSDT           │
│                    2024-01-15 14:23:07.451 UTC                  │
├──────────┬───────────┬────────────────────────────────────────  │
│ Signal   │   Value   │  Meta                                    │
├──────────┼───────────┼────────────────────────────────────────  │
│ obi      │  +0.3142  │  obi_1=+0.31  obi_5=+0.27  obi_10=+0.22│
│ qdr      │  +0.1823  │  qdr_bid=0.05  qdr_ask=0.23            │
│ tai      │  +0.4412  │  count_hz=12.3  buy_hz=8.1  sell_hz=4.2│
│ wmp      │  +2.14    │  wmp=43211.14  micro=43211.92           │
│ ofi      │  +0.2211  │  cumulative_ofi=+182.3                  │
│ regime   │  FAST     │  rv=0.00031  trade_hz=12.3              │
╰──────────┴───────────┴────────────────────────────────────────  │
  Signals/s: 47.3   Book updates: 1,234   Latency p99: 43 µs
"""
from __future__ import annotations

import asyncio
import threading
from collections import defaultdict
from datetime import datetime, timezone

from rich.console import Console
from rich.live import Live
from rich.table import Table
from rich.text import Text

from micro_signal.config import CONFIG
from micro_signal.signals.base import SignalResult


def _fmt_value(v: float) -> Text:
    """Format with sign and color."""
    s = f"{v:+.4f}"
    if v > 0.01:
        return Text(s, style="bold green")
    elif v < -0.01:
        return Text(s, style="bold red")
    else:
        return Text(s, style="dim")


def _fmt_meta(meta: dict) -> str:
    """Render the most important meta fields as a compact string."""
    SKIP = {"window_ms", "n_updates"}
    parts = []
    for k, v in meta.items():
        if k in SKIP:
            continue
        if isinstance(v, float):
            parts.append(f"{k}={v:+.4f}")
        elif isinstance(v, bool):
            parts.append(f"{k}={'T' if v else 'F'}")
        elif isinstance(v, int):
            parts.append(f"{k}={v}")
        else:
            parts.append(f"{k}={v}")
        if len(parts) >= 5:
            break
    return "  ".join(parts)


class ConsoleOutput:
    """
    Thread-safe Rich live display.

    Call `handler(result)` from the pipeline; the live display
    refreshes at the configured rate.
    """

    def __init__(self, symbol: str) -> None:
        self._symbol = symbol
        self._refresh_hz = CONFIG.output.console_refresh_hz
        self._latest: dict[str, SignalResult] = {}
        self._lock = threading.Lock()
        self._console = Console()
        self._book_count = 0
        self._signal_count = 0
        self._latency_p99: float = 0.0

    def handler(self, result: SignalResult) -> None:
        with self._lock:
            self._latest[result.name] = result
            self._signal_count += 1

    def update_stats(self, book_count: int, latency_p99: float) -> None:
        with self._lock:
            self._book_count = book_count
            self._latency_p99 = latency_p99

    def _build_table(self) -> Table:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] + " UTC"

        table = Table(
            title=f"Microstructure Signal Monitor — {self._symbol.upper()}\n{now}",
            show_header=True,
            header_style="bold cyan",
            border_style="bright_blue",
            min_width=90,
        )
        table.add_column("Signal", style="bold white", width=10)
        table.add_column("Value", width=12, justify="right")
        table.add_column("Meta", style="dim", no_wrap=False)

        SIGNAL_ORDER = ["regime", "obi", "qdr", "tai", "wmp", "ofi"]

        with self._lock:
            latest = dict(self._latest)
            book_count = self._book_count
            signal_count = self._signal_count
            lat = self._latency_p99

        for name in SIGNAL_ORDER:
            result = latest.get(name)
            if result is None:
                table.add_row(name, Text("—", style="dim"), "")
                continue

            if name == "regime":
                regime_val = result.meta.get("regime", "?")
                color = "bold green" if regime_val == "FAST" else "bold yellow"
                val_text = Text(regime_val, style=color)
            else:
                val_text = _fmt_value(result.value)

            table.add_row(name, val_text, _fmt_meta(result.meta))

        table.add_section()
        table.add_row(
            Text("stats", style="dim"),
            Text(f"sig/s: {signal_count}", style="dim"),
            Text(f"book updates: {book_count:,}   lat p99: {lat:.0f} µs", style="dim"),
        )
        return table

    async def run_display(self) -> None:
        """Async task that refreshes the display at `refresh_hz`."""
        interval = 1.0 / self._refresh_hz
        with Live(self._build_table(), refresh_per_second=self._refresh_hz,
                  console=self._console) as live:
            while True:
                await asyncio.sleep(interval)
                live.update(self._build_table())
