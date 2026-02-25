"""
Binance Spot WebSocket feed.

Streams
-------
  {symbol}@depth@100ms  — incremental L2 depth updates (100 ms batches)
  {symbol}@trade        — individual trade events

Synchronisation protocol (Binance docs §Manage a local order book)
--------------------------------------------------------------------
1. Open WebSocket stream — buffer any updates received.
2. Fetch REST snapshot via GET /api/v3/depth?limit=N.
3. Discard buffered updates where final_update_id <= lastUpdateId (REST).
4. Apply remaining buffered updates, then continue from stream.

Reference: https://binance-docs.github.io/apidocs/spot/en/#how-to-manage-a-local-order-book-correctly
"""
from __future__ import annotations

import asyncio
import json
import logging
from collections import deque
from time import time_ns

import aiohttp
import websockets

from micro_signal.config import CONFIG
from micro_signal.feed.base import BaseFeed, TradeEvent
from micro_signal.orderbook.book import OrderBook

log = logging.getLogger(__name__)


class BinanceFeed(BaseFeed):
    """
    Live Binance order book + trade feed.

    Maintains a local OrderBook, keeps it synchronised with the exchange,
    and pushes BookSnapshot / TradeEvent objects into the provided queues.
    """

    RECONNECT_DELAY_S = 2.0
    MAX_RECONNECT_ATTEMPTS = 10

    def __init__(self, book_queue: asyncio.Queue, trade_queue: asyncio.Queue) -> None:
        super().__init__(book_queue, trade_queue)
        self._cfg = CONFIG.feed
        self._book = OrderBook(self._cfg.symbol.upper())
        self._ws_depth: websockets.WebSocketClientProtocol | None = None
        self._ws_trade: websockets.WebSocketClientProtocol | None = None
        self._depth_buffer: deque[dict] = deque()
        self._synced = False

    # ------------------------------------------------------------------
    # Public interface
    # ------------------------------------------------------------------

    async def connect(self) -> None:
        """Open both WebSocket streams and run the sync protocol."""
        attempt = 0
        while self._running and attempt < self.MAX_RECONNECT_ATTEMPTS:
            try:
                await self._run_streams()
            except (websockets.exceptions.ConnectionClosed, OSError) as exc:
                attempt += 1
                log.warning(
                    "Feed disconnected (%s). Reconnect attempt %d/%d in %.1fs",
                    exc, attempt, self.MAX_RECONNECT_ATTEMPTS, self.RECONNECT_DELAY_S,
                )
                self._synced = False
                self._depth_buffer.clear()
                await asyncio.sleep(self.RECONNECT_DELAY_S)
            except asyncio.CancelledError:
                break

    async def disconnect(self) -> None:
        for ws in (self._ws_depth, self._ws_trade):
            if ws and not ws.closed:
                await ws.close()

    # ------------------------------------------------------------------
    # Internal stream management
    # ------------------------------------------------------------------

    async def _run_streams(self) -> None:
        """Open both streams and run them concurrently."""
        base = self._cfg.binance_ws_base
        depth_url = f"{base}?streams={self._cfg.binance_depth_stream}"
        trade_url = f"{base}?streams={self._cfg.binance_trade_stream}"

        async with websockets.connect(depth_url) as ws_depth, \
                   websockets.connect(trade_url) as ws_trade:
            self._ws_depth = ws_depth
            self._ws_trade = ws_trade
            log.info("Connected to Binance streams: depth + trade (%s)", self._cfg.symbol)

            # Run depth listener (which also handles sync) + trade listener concurrently
            await asyncio.gather(
                self._depth_listener(ws_depth),
                self._trade_listener(ws_trade),
            )

    async def _depth_listener(self, ws: websockets.WebSocketClientProtocol) -> None:
        """Receive depth updates, buffer them, then sync and apply."""
        async for raw in ws:
            msg = json.loads(raw)
            data = msg.get("data", msg)

            if not self._synced:
                self._depth_buffer.append(data)
                # Attempt sync once we have at least a few updates buffered
                if len(self._depth_buffer) >= 3:
                    await self._synchronise()
            else:
                self._apply_depth_update(data)

    async def _trade_listener(self, ws: websockets.WebSocketClientProtocol) -> None:
        """Receive trade events and push to the trade queue."""
        async for raw in ws:
            msg = json.loads(raw)
            data = msg.get("data", msg)
            event = self._parse_trade(data)
            if event:
                await self._trade_q.put(event)

    # ------------------------------------------------------------------
    # Order book synchronisation
    # ------------------------------------------------------------------

    async def _synchronise(self) -> None:
        """
        Fetch REST snapshot and replay buffered updates per Binance protocol.
        """
        try:
            async with aiohttp.ClientSession() as session:
                async with session.get(self._cfg.binance_rest_snapshot) as resp:
                    snap = await resp.json()
        except Exception as exc:
            log.warning("Failed to fetch REST snapshot: %s", exc)
            return

        last_id = snap["lastUpdateId"]
        self._book.apply_snapshot(snap["bids"], snap["asks"], last_id)
        log.info("Snapshot applied. lastUpdateId=%d  book_bids=%d  book_asks=%d",
                 last_id, len(self._book.bids), len(self._book.asks))

        # Replay buffered updates that came after the snapshot
        while self._depth_buffer:
            upd = self._depth_buffer.popleft()
            final_u = upd.get("u", 0)
            first_u = upd.get("U", 0)
            # Discard stale updates
            if final_u <= last_id:
                continue
            # First valid update must satisfy: U <= lastUpdateId+1 <= u
            if first_u > last_id + 1:
                log.warning("Gap in depth stream — resetting sync")
                self._depth_buffer.clear()
                return
            self._book.apply_update(upd["b"], upd["a"], final_u)

        self._synced = True
        log.info("Order book synchronised for %s", self._book.symbol)

    def _apply_depth_update(self, data: dict) -> None:
        """Apply a single incremental depth update and publish a snapshot."""
        final_u = data.get("u", 0)

        # Guard against out-of-order messages
        if final_u <= self._book.last_update_id:
            return

        self._book.apply_update(data["b"], data["a"], final_u)

        if self._book.is_crossed():
            log.warning("Crossed book detected — skipping snapshot")
            return

        snap = self._book.snapshot(depth=self._cfg.depth_levels)
        self._book_q.put_nowait(snap)

    # ------------------------------------------------------------------
    # Trade parsing
    # ------------------------------------------------------------------

    @staticmethod
    def _parse_trade(data: dict) -> TradeEvent | None:
        try:
            # Binance trade stream field names
            side = "SELL" if data.get("m", False) else "BUY"  # m=True → maker is buyer → aggressor is SELL
            return TradeEvent(
                symbol=data["s"],
                ts_ns=data["T"] * 1_000_000,   # ms → ns
                price=float(data["p"]),
                qty=float(data["q"]),
                side=side,
                trade_id=int(data["t"]),
            )
        except (KeyError, ValueError) as exc:
            log.debug("Unparseable trade event: %s — %s", data, exc)
            return None
