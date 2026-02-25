"""
Tests for signal generators.

Uses synthetic BookSnapshot / TradeEvent objects so no live
exchange connection is needed.
"""
from __future__ import annotations

import time

import pytest

from micro_signal.feed.base import TradeEvent
from micro_signal.orderbook.book import OrderBook, PriceLevel
from micro_signal.orderbook.snapshot import BookSnapshot
from micro_signal.signals.flow_imbalance import FlowImbalanceSignal
from micro_signal.signals.imbalance import OrderBookImbalanceSignal
from micro_signal.signals.queue_depletion import QueueDepletionSignal
from micro_signal.signals.regime import MarketRegime, RegimeSignal
from micro_signal.signals.trade_intensity import TradeIntensitySignal
from micro_signal.signals.weighted_mid import WeightedMidSignal


# ---------------------------------------------------------------------------
# Helper factories
# ---------------------------------------------------------------------------

def make_snap(
    bids: list[tuple[float, float]],
    asks: list[tuple[float, float]],
    ts_ms: float | None = None,
) -> BookSnapshot:
    ts_ns = int((ts_ms if ts_ms is not None else time.time() * 1000) * 1e6)
    return BookSnapshot(
        symbol="BTCUSDT",
        ts_ns=ts_ns,
        bids=[PriceLevel(p, q) for p, q in bids],
        asks=[PriceLevel(p, q) for p, q in asks],
        last_update_id=1,
    )


def make_trade(
    side: str = "BUY",
    qty: float = 1.0,
    price: float = 100.0,
    ts_ms: float | None = None,
) -> TradeEvent:
    ts_ns = int((ts_ms if ts_ms is not None else time.time() * 1000) * 1e6)
    return TradeEvent(
        symbol="BTCUSDT",
        ts_ns=ts_ns,
        price=price,
        qty=qty,
        side=side,
        trade_id=1,
    )


# ---------------------------------------------------------------------------
# OrderBookImbalanceSignal
# ---------------------------------------------------------------------------

class TestOBISignal:
    def test_balanced_book(self):
        sig = OrderBookImbalanceSignal()
        snap = make_snap(bids=[(100.0, 5.0)], asks=[(101.0, 5.0)])
        result = sig.on_book(snap)
        assert result is not None
        assert result.value == pytest.approx(0.0)

    def test_bid_heavy(self):
        sig = OrderBookImbalanceSignal()
        snap = make_snap(bids=[(100.0, 9.0)], asks=[(101.0, 1.0)])
        result = sig.on_book(snap)
        assert result.value == pytest.approx(0.8)

    def test_ask_heavy(self):
        sig = OrderBookImbalanceSignal()
        snap = make_snap(bids=[(100.0, 1.0)], asks=[(101.0, 9.0)])
        result = sig.on_book(snap)
        assert result.value == pytest.approx(-0.8)

    def test_no_result_on_empty_book(self):
        sig = OrderBookImbalanceSignal()
        snap = make_snap(bids=[], asks=[])
        assert sig.on_book(snap) is None

    def test_multi_level_obi_in_meta(self):
        sig = OrderBookImbalanceSignal()
        snap = make_snap(
            bids=[(100.0, 5.0), (99.0, 3.0)],
            asks=[(101.0, 4.0), (102.0, 2.0)],
        )
        result = sig.on_book(snap)
        assert "obi_1" in result.meta
        assert "obi_5" in result.meta

    def test_value_bounds(self):
        sig = OrderBookImbalanceSignal()
        for bid_qty, ask_qty in [(0.001, 9999), (9999, 0.001), (1, 1)]:
            snap = make_snap(bids=[(100.0, bid_qty)], asks=[(101.0, ask_qty)])
            r = sig.on_book(snap)
            assert -1.0 <= r.value <= 1.0

    def test_trade_returns_none(self):
        sig = OrderBookImbalanceSignal()
        assert sig.on_trade(make_trade()) is None


# ---------------------------------------------------------------------------
# QueueDepletionSignal
# ---------------------------------------------------------------------------

class TestQDRSignal:
    def test_needs_two_snapshots(self):
        sig = QueueDepletionSignal()
        snap = make_snap(bids=[(100.0, 5.0)], asks=[(101.0, 5.0)], ts_ms=0.0)
        assert sig.on_book(snap) is None

    def test_shrinking_ask_positive_net(self):
        """Ask queue shrinking = ask_depletion - bid_depletion > 0."""
        sig = QueueDepletionSignal()
        sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 10.0)], ts_ms=0.0))
        result = sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 2.0)], ts_ms=200.0))
        assert result.value > 0

    def test_shrinking_bid_negative_net(self):
        sig = QueueDepletionSignal()
        sig.on_book(make_snap([(100.0, 10.0)], [(101.0, 5.0)], ts_ms=0.0))
        result = sig.on_book(make_snap([(100.0, 2.0)], [(101.0, 5.0)], ts_ms=200.0))
        assert result.value < 0

    def test_price_move_flagged(self):
        sig = QueueDepletionSignal()
        sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=0.0))
        # Ask price jumped — should flag price_moved
        result = sig.on_book(make_snap([(100.0, 5.0)], [(102.0, 5.0)], ts_ms=200.0))
        assert result.meta["ask_price_moved"] is True


# ---------------------------------------------------------------------------
# TradeIntensitySignal
# ---------------------------------------------------------------------------

class TestTAISignal:
    def test_buy_heavy_flow(self):
        sig = TradeIntensitySignal()
        now = 1_000_000.0  # ms
        for _ in range(8):
            sig.on_trade(make_trade("BUY", qty=1.0, ts_ms=now))
        for _ in range(2):
            sig.on_trade(make_trade("SELL", qty=1.0, ts_ms=now))
        snap = make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=now + 10)
        result = sig.on_book(snap)
        assert result.value > 0   # net buy pressure

    def test_sell_heavy_flow(self):
        sig = TradeIntensitySignal()
        now = 1_000_000.0
        for _ in range(2):
            sig.on_trade(make_trade("BUY", qty=1.0, ts_ms=now))
        for _ in range(8):
            sig.on_trade(make_trade("SELL", qty=1.0, ts_ms=now))
        snap = make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=now + 10)
        result = sig.on_book(snap)
        assert result.value < 0

    def test_meta_has_count_hz(self):
        sig = TradeIntensitySignal()
        now = 1_000_000.0
        sig.on_trade(make_trade("BUY", qty=1.0, ts_ms=now))
        result = sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=now + 10))
        assert "count_hz" in result.meta
        assert result.meta["count_hz"] >= 0


# ---------------------------------------------------------------------------
# WeightedMidSignal
# ---------------------------------------------------------------------------

class TestWMPSignal:
    def test_balanced_book_zero_deviation(self):
        """When V_bid == V_ask, WMP == mid_price → deviation == 0."""
        sig = WeightedMidSignal()
        snap = make_snap([(100.0, 5.0)], [(101.0, 5.0)])
        result = sig.on_book(snap)
        assert result.value == pytest.approx(0.0, abs=1e-8)

    def test_thick_bid_pulls_wmp_up(self):
        """Thick bid → WMP > mid → positive deviation."""
        sig = WeightedMidSignal()
        snap = make_snap([(100.0, 9.0)], [(101.0, 1.0)])
        result = sig.on_book(snap)
        assert result.value > 0   # WMP above mid (101 * 9 + 100 * 1) / 10 = 100.9 > 100.5

    def test_thick_ask_pulls_wmp_down(self):
        sig = WeightedMidSignal()
        snap = make_snap([(100.0, 1.0)], [(101.0, 9.0)])
        result = sig.on_book(snap)
        assert result.value < 0

    def test_micro_price_in_meta(self):
        sig = WeightedMidSignal()
        snap = make_snap(
            [(100.0, 5.0), (99.0, 3.0)],
            [(101.0, 4.0), (102.0, 2.0)],
        )
        result = sig.on_book(snap)
        assert "micro_price" in result.meta
        assert result.meta["micro_price"] is not None

    def test_empty_book_returns_none(self):
        sig = WeightedMidSignal()
        snap = make_snap([], [])
        assert sig.on_book(snap) is None


# ---------------------------------------------------------------------------
# FlowImbalanceSignal
# ---------------------------------------------------------------------------

class TestOFISignal:
    def test_growing_bid_positive_ofi(self):
        """Same bid price, qty increases → positive delta_bid → positive OFI."""
        sig = FlowImbalanceSignal()
        sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=0.0))
        result = sig.on_book(make_snap([(100.0, 8.0)], [(101.0, 5.0)], ts_ms=100.0))
        assert result.meta["delta_bid"] > 0

    def test_bid_price_rises_full_positive_delta(self):
        sig = FlowImbalanceSignal()
        sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=0.0))
        # Bid price jumps → new level → full qty is positive delta
        result = sig.on_book(make_snap([(100.5, 3.0)], [(101.0, 5.0)], ts_ms=100.0))
        assert result.meta["delta_bid"] == pytest.approx(3.0)

    def test_value_bounded(self):
        sig = FlowImbalanceSignal()
        for i in range(20):
            sig.on_book(make_snap([(100.0, float(i))], [(101.0, float(i))], ts_ms=float(i * 100)))
        result = sig.on_book(make_snap([(100.0, 100.0)], [(101.0, 1.0)], ts_ms=2100.0))
        assert -1.0 <= result.value <= 1.0


# ---------------------------------------------------------------------------
# RegimeSignal
# ---------------------------------------------------------------------------

class TestRegimeSignal:
    def test_returns_unknown_with_no_data(self):
        sig = RegimeSignal()
        snap = make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=0.0)
        result = sig.on_book(snap)
        assert result.meta["regime"] == MarketRegime.UNKNOWN.value

    def test_high_trade_rate_leads_to_fast(self):
        sig = RegimeSignal()
        now = 1_000_000.0  # far from epoch 0 to avoid window issues
        # Feed many trades quickly
        for i in range(50):
            sig.on_trade(make_trade(ts_ms=now + i * 10))

        # Feed several mid-price snapshots with small returns (low vol)
        for i in range(20):
            mid = 100.0 + 0.0001 * (i % 3)
            sig.on_book(make_snap(
                [(mid - 0.5, 5.0)],
                [(mid + 0.5, 5.0)],
                ts_ms=now + i * 50,
            ))

        # Final check
        result = sig.on_book(make_snap([(100.0, 5.0)], [(101.0, 5.0)], ts_ms=now + 1100.0))
        # High trade rate should push toward FAST
        assert result.meta["fast_rate"] is True

    def test_regime_value_encoding(self):
        """FAST → +1.0, SLOW → -1.0, UNKNOWN → 0.0."""
        sig = RegimeSignal()
        snap = make_snap([(100.0, 5.0)], [(101.0, 5.0)])
        result = sig.on_book(snap)
        assert result.value in (0.0, 1.0, -1.0)
