"""Tests for the OrderBook data structure."""
from __future__ import annotations

import pytest

from micro_signal.orderbook.book import OrderBook, Side, HalfBook


class TestHalfBook:
    def test_bid_ordering(self):
        """Best bid should be highest price."""
        hb = HalfBook(Side.BID)
        hb.update(100.0, 5.0)
        hb.update(101.0, 3.0)
        hb.update(99.0, 7.0)
        assert hb.best().price == 101.0

    def test_ask_ordering(self):
        """Best ask should be lowest price."""
        hb = HalfBook(Side.ASK)
        hb.update(100.0, 5.0)
        hb.update(101.0, 3.0)
        hb.update(99.0, 7.0)
        assert hb.best().price == 99.0

    def test_remove_on_zero_qty(self):
        hb = HalfBook(Side.BID)
        hb.update(100.0, 5.0)
        hb.update(100.0, 0.0)   # should remove
        assert hb.best() is None

    def test_top_n(self):
        hb = HalfBook(Side.BID)
        for px in [100, 101, 102, 103]:
            hb.update(float(px), 1.0)
        top3 = hb.top_n(3)
        assert len(top3) == 3
        assert top3[0].price == 103.0
        assert top3[1].price == 102.0
        assert top3[2].price == 101.0

    def test_total_qty(self):
        hb = HalfBook(Side.ASK)
        hb.update(100.0, 2.0)
        hb.update(101.0, 3.0)
        hb.update(102.0, 5.0)
        assert hb.total_qty(2) == pytest.approx(5.0)  # 2.0 + 3.0


class TestOrderBook:
    def _make_book(self) -> OrderBook:
        book = OrderBook("BTCUSDT")
        book.apply_snapshot(
            bids=[["100.0", "5.0"], ["99.0", "3.0"], ["98.0", "2.0"]],
            asks=[["101.0", "4.0"], ["102.0", "6.0"], ["103.0", "1.0"]],
            last_update_id=1000,
        )
        return book

    def test_best_bid_ask(self):
        book = self._make_book()
        assert book.best_bid.price == 100.0
        assert book.best_ask.price == 101.0

    def test_mid_price(self):
        book = self._make_book()
        assert book.mid_price == pytest.approx(100.5)

    def test_spread(self):
        book = self._make_book()
        assert book.spread == pytest.approx(1.0)

    def test_apply_update_modify(self):
        book = self._make_book()
        book.apply_update(
            bids=[["100.0", "8.0"]],   # update existing level
            asks=[],
            final_update_id=1001,
        )
        assert book.best_bid.qty == pytest.approx(8.0)

    def test_apply_update_remove(self):
        book = self._make_book()
        book.apply_update(
            bids=[["100.0", "0.0"]],   # remove best bid
            asks=[],
            final_update_id=1001,
        )
        assert book.best_bid.price == pytest.approx(99.0)

    def test_apply_update_new_level(self):
        book = self._make_book()
        book.apply_update(
            bids=[["100.5", "2.0"]],   # new level between bid/ask
            asks=[],
            final_update_id=1001,
        )
        assert book.best_bid.price == pytest.approx(100.5)

    def test_snapshot_depth(self):
        book = self._make_book()
        snap = book.snapshot(depth=2)
        assert len(snap.bids) == 2
        assert len(snap.asks) == 2

    def test_is_crossed_false(self):
        book = self._make_book()
        assert not book.is_crossed()

    def test_is_crossed_true(self):
        book = OrderBook("TEST")
        book.apply_snapshot(
            bids=[["102.0", "1.0"]],
            asks=[["101.0", "1.0"]],
            last_update_id=1,
        )
        assert book.is_crossed()

    def test_stale_update_ignored_via_update_id(self):
        book = self._make_book()
        # Update ID lower than current → should still be applied
        # (filtering is done in the feed layer, not the book itself)
        book.apply_update([["100.0", "10.0"]], [], 999)
        assert book.best_bid.qty == pytest.approx(10.0)
