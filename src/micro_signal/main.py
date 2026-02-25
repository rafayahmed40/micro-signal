"""
micro-signal — entry point
==========================

Usage
-----
    python -m micro_signal                   # defaults: Binance, BTCUSDT
    python -m micro_signal --symbol ethusdt  # different symbol
    python -m micro_signal --csv             # also write to signals.csv
    python -m micro_signal --no-console      # headless (CSV only)

Environment variables (optional, override via .env)
----------------------------------------------------
    SIGNAL_CSV_PATH   path for CSV output (default: signals.csv)
"""
from __future__ import annotations

import argparse
import asyncio
import logging
import signal as _signal
import sys

from micro_signal.config import CONFIG
from micro_signal.engine.pipeline import SignalPipeline
from micro_signal.feed.binance import BinanceFeed
from micro_signal.output.console import ConsoleOutput
from micro_signal.output.writer import CsvWriter
from micro_signal.signals import (
    FlowImbalanceSignal,
    OrderBookImbalanceSignal,
    QueueDepletionSignal,
    RegimeSignal,
    TradeIntensitySignal,
    WeightedMidSignal,
)

log = logging.getLogger("micro_signal")


def _configure_logging(verbose: bool) -> None:
    level = logging.DEBUG if verbose else logging.WARNING
    logging.basicConfig(
        level=level,
        format="%(asctime)s [%(levelname)s] %(name)s: %(message)s",
        datefmt="%H:%M:%S",
    )


def _parse_args() -> argparse.Namespace:
    p = argparse.ArgumentParser(
        description="Real-time microstructure signal generator",
        formatter_class=argparse.ArgumentDefaultsHelpFormatter,
    )
    p.add_argument("--symbol", default="btcusdt",
                   help="Trading pair symbol (lowercase)")
    p.add_argument("--exchange", choices=["binance"], default="binance",
                   help="Exchange to connect to")
    p.add_argument("--depth", type=int, default=20,
                   help="Number of order book levels to maintain")
    p.add_argument("--csv", action="store_true",
                   help="Write signals to CSV (path from SIGNAL_CSV_PATH env or signals.csv)")
    p.add_argument("--csv-path", default=None,
                   help="Override CSV output path")
    p.add_argument("--no-console", action="store_true",
                   help="Disable Rich console output (useful with --csv)")
    p.add_argument("--verbose", action="store_true",
                   help="Enable DEBUG logging")
    return p.parse_args()


async def _main(args: argparse.Namespace) -> None:
    # Apply CLI overrides to config
    CONFIG.feed.symbol = args.symbol.lower()
    CONFIG.feed.depth_levels = args.depth
    CONFIG.output.console = not args.no_console
    if args.csv_path:
        CONFIG.output.csv_path = args.csv_path

    sym = CONFIG.feed.symbol.upper()
    log.info("Starting micro-signal  symbol=%s  exchange=%s", sym, args.exchange)

    # --- Queues ---
    book_q: asyncio.Queue = asyncio.Queue(maxsize=1_000)
    trade_q: asyncio.Queue = asyncio.Queue(maxsize=10_000)

    # --- Signals ---
    signals = [
        RegimeSignal(),
        OrderBookImbalanceSignal(),
        QueueDepletionSignal(),
        TradeIntensitySignal(),
        WeightedMidSignal(),
        FlowImbalanceSignal(),
    ]

    # --- Pipeline ---
    pipeline = SignalPipeline(signals=signals)
    pipeline.attach_queues(book_q, trade_q)

    # --- Output handlers ---
    console_out: ConsoleOutput | None = None
    csv_writer: CsvWriter | None = None

    if CONFIG.output.console:
        console_out = ConsoleOutput(symbol=sym)
        pipeline.add_handler(console_out.handler)

    if args.csv or CONFIG.output.csv_path:
        csv_writer = CsvWriter(path=args.csv_path or CONFIG.output.csv_path)
        pipeline.add_handler(csv_writer.handler)
        log.info("CSV output → %s", csv_writer.path)

    # --- Feed ---
    feed = BinanceFeed(book_queue=book_q, trade_queue=trade_q)

    # --- Graceful shutdown ---
    loop = asyncio.get_running_loop()
    shutdown_event = asyncio.Event()

    def _on_signal(*_):
        log.info("Shutdown signal received")
        shutdown_event.set()

    for sig in (_signal.SIGINT, _signal.SIGTERM):
        loop.add_signal_handler(sig, _on_signal)

    # --- Periodic latency stats logger ---
    async def _stats_task() -> None:
        book_updates = 0
        while not shutdown_event.is_set():
            await asyncio.sleep(5.0)
            stats = pipeline.latency_summary
            book_updates = pipeline.result_count
            if stats:
                log.info(
                    "Pipeline stats: results=%d  p50=%.1fµs  p99=%.1fµs  max=%.1fµs",
                    book_updates, stats.get("p50_us", 0),
                    stats.get("p99_us", 0), stats.get("max_us", 0),
                )
                if console_out:
                    console_out.update_stats(
                        book_count=book_updates,
                        latency_p99=stats.get("p99_us", 0),
                    )

    # --- Gather all tasks ---
    tasks = [
        asyncio.create_task(feed.run(), name="feed"),
        asyncio.create_task(pipeline.run(), name="pipeline"),
        asyncio.create_task(_stats_task(), name="stats"),
    ]

    if console_out:
        tasks.append(asyncio.create_task(console_out.run_display(), name="display"))

    # Run until shutdown or first exception
    done, pending = await asyncio.wait(
        tasks + [asyncio.create_task(shutdown_event.wait(), name="shutdown")],
        return_when=asyncio.FIRST_COMPLETED,
    )

    # Cancel remaining tasks
    for task in pending:
        task.cancel()
        try:
            await task
        except (asyncio.CancelledError, Exception):
            pass

    # Cleanup
    if csv_writer:
        csv_writer.close()
        print(f"\nWrote {csv_writer.row_count:,} signal rows to {csv_writer.path}")

    # Log final stats
    final_stats = pipeline.latency_summary
    if final_stats:
        print(f"Pipeline processed {pipeline.result_count:,} signal events")
        print(f"Latency  p50={final_stats.get('p50_us', 0):.1f}µs  "
              f"p99={final_stats.get('p99_us', 0):.1f}µs  "
              f"max={final_stats.get('max_us', 0):.1f}µs")


def cli() -> None:
    args = _parse_args()
    _configure_logging(args.verbose)
    try:
        asyncio.run(_main(args))
    except KeyboardInterrupt:
        pass


if __name__ == "__main__":
    cli()
