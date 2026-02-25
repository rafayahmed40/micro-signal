"""Tests for rolling statistics primitives."""
from __future__ import annotations

import time

import pytest

from micro_signal.engine.rolling import EWM, RollingStats, RollingWindow


class TestRollingWindow:
    def test_empty(self):
        w = RollingWindow(window_ms=1000)
        assert w.count() == 0
        assert w.mean() is None
        assert w.sum() == 0.0
        assert w.latest() is None

    def test_single_value(self):
        w = RollingWindow(window_ms=1000)
        w.append(1000.0, 5.0)
        assert w.count() == 1
        assert w.mean() == pytest.approx(5.0)
        assert w.sum() == pytest.approx(5.0)

    def test_prunes_old_entries(self):
        w = RollingWindow(window_ms=500)
        w.append(0.0, 1.0)
        w.append(300.0, 2.0)
        w.append(600.0, 3.0)  # this prunes ts=0.0 (600-0 > 500)
        assert w.count() == 2
        vals = list(w.values())
        assert 1.0 not in vals

    def test_rate_per_sec(self):
        w = RollingWindow(window_ms=1000)
        for i in range(10):
            w.append(float(i * 100), 1.0)   # 10 events over 900ms
        rate = w.rate_per_sec()
        # 10 events / 0.9s ≈ 11.11
        assert 10.0 < rate < 13.0

    def test_std_requires_two_samples(self):
        w = RollingWindow(window_ms=1000)
        w.append(0.0, 1.0)
        assert w.std() is None
        w.append(100.0, 2.0)
        assert w.std() is not None

    def test_max_size_evicts(self):
        w = RollingWindow(window_ms=999_999, max_size=5)
        for i in range(10):
            w.append(float(i), float(i))
        assert w.count() == 5

    def test_values_array_length(self):
        w = RollingWindow(window_ms=5000)
        for i in range(20):
            w.append(float(i * 100), float(i))
        assert len(w.values()) == 20


class TestRollingStats:
    def test_welford_mean(self):
        rs = RollingStats()
        vals = [1.0, 2.0, 3.0, 4.0, 5.0]
        for v in vals:
            rs.update(v)
        assert rs.mean == pytest.approx(3.0)

    def test_welford_variance(self):
        rs = RollingStats()
        for v in [2.0, 4.0, 4.0, 4.0, 5.0, 5.0, 7.0, 9.0]:
            rs.update(v)
        # Sample variance ≈ 4.571
        assert rs.variance == pytest.approx(4.571, rel=1e-2)

    def test_variance_none_before_two_samples(self):
        rs = RollingStats()
        rs.update(1.0)
        assert rs.variance is None

    def test_reset(self):
        rs = RollingStats()
        rs.update(10.0)
        rs.update(20.0)
        rs.reset()
        assert rs.count == 0
        assert rs.variance is None


class TestEWM:
    def test_first_value_is_seed(self):
        ewm = EWM(span=10)
        result = ewm.update(5.0)
        assert result == pytest.approx(5.0)

    def test_smoothing(self):
        ewm = EWM(span=3)   # alpha = 0.5
        ewm.update(10.0)
        result = ewm.update(0.0)
        # 0.5 * 0.0 + 0.5 * 10.0 = 5.0
        assert result == pytest.approx(5.0)

    def test_value_none_before_init(self):
        ewm = EWM(span=5)
        assert ewm.value is None

    def test_converges(self):
        ewm = EWM(span=5)
        for _ in range(100):
            ewm.update(1.0)
        assert ewm.value == pytest.approx(1.0, abs=1e-6)
