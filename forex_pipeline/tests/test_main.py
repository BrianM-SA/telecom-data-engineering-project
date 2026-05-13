"""
Unit tests for Forex Persistence Service
Run: python -m pytest tests/ -v
"""

import sys
import os
from datetime import datetime

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import main


# ── bucket_time ────────────────────────────────────────────────────────────────

class TestBucketTime:
    def test_m1_floors_to_minute(self):
        ts = datetime(2024, 1, 1, 10, 23, 45)
        result = main.bucket_time(ts, 1)
        assert result == datetime(2024, 1, 1, 10, 23, 0)

    def test_m30_floors_to_30_min(self):
        ts = datetime(2024, 1, 1, 10, 47, 12)
        result = main.bucket_time(ts, 30)
        assert result == datetime(2024, 1, 1, 10, 30, 0)

    def test_h1_floors_to_hour(self):
        ts = datetime(2024, 1, 1, 10, 59, 59)
        result = main.bucket_time(ts, 60)
        assert result == datetime(2024, 1, 1, 10, 0, 0)

    def test_m30_on_boundary(self):
        ts = datetime(2024, 1, 1, 10, 30, 0)
        result = main.bucket_time(ts, 30)
        assert result == datetime(2024, 1, 1, 10, 30, 0)

    def test_m1_strips_seconds(self):
        ts = datetime(2024, 1, 1, 9, 5, 59)
        result = main.bucket_time(ts, 1)
        assert result == datetime(2024, 1, 1, 9, 5, 0)


# ── EMATracker ─────────────────────────────────────────────────────────────────

class TestEMATracker:
    def test_returns_none_until_seeded(self):
        ema = main.EMATracker(3)
        assert ema.update(10) is None
        assert ema.update(20) is None

    def test_seeds_from_sma_at_period(self):
        ema = main.EMATracker(3)
        ema.update(10)
        ema.update(20)
        result = ema.update(30)
        assert result == pytest.approx(20.0)  # SMA(10,20,30) = 20

    def test_updates_after_seeding(self):
        ema = main.EMATracker(3)
        ema.update(10)
        ema.update(20)
        ema.update(30)   # seeded at 20
        result = ema.update(40)
        # k = 2/(3+1) = 0.5 → 40*0.5 + 20*0.5 = 30
        assert result == pytest.approx(30.0)

    def test_ema8_longer_seed(self):
        ema = main.EMATracker(8)
        for i in range(7):
            assert ema.update(float(i + 1)) is None
        result = ema.update(8.0)
        assert result == pytest.approx(4.5)   # SMA(1..8)

    def test_constant_price_ema_equals_price(self):
        ema = main.EMATracker(3)
        for _ in range(100):
            result = ema.update(5.0)
        assert result == pytest.approx(5.0)


# ── ATRTracker ─────────────────────────────────────────────────────────────────

class TestATRTracker:
    def test_returns_none_until_seeded(self):
        atr = main.ATRTracker(3)
        assert atr.update(10, 8, 9) is None
        assert atr.update(11, 9, 10) is None

    def test_seeds_from_average_tr(self):
        atr = main.ATRTracker(3)
        atr.update(10, 8, 9)    # TR = 2
        atr.update(12, 9, 11)   # TR = 3 (max(3, |12-9|, |9-9|))
        result = atr.update(13, 10, 12)  # TR = 3 (max(3, |13-11|, |10-11|))
        assert result == pytest.approx((2 + 3 + 3) / 3)

    def test_zero_range_candle(self):
        atr = main.ATRTracker(3)
        for _ in range(3):
            result = atr.update(5.0, 5.0, 5.0)
        assert result == pytest.approx(0.0)

    def test_atr_uses_prev_close_for_true_range(self):
        atr = main.ATRTracker(2)
        atr.update(10, 8, 9)   # TR = 2, no prev close
        result = atr.update(10, 9, 9)  # TR = max(1, |10-9|, |9-9|) = 1
        assert result == pytest.approx(1.5)  # SMA(2, 1)


# ── CandleBuffer ───────────────────────────────────────────────────────────────

class TestCandleBuffer:
    def test_no_candle_completed_on_first_tick(self):
        buf = main.CandleBuffer()
        result = buf.add_tick("WAKMRV", 1.45, datetime(2024, 1, 1, 10, 0, 0))
        assert result == []

    def test_candle_completed_when_bucket_changes(self):
        buf = main.CandleBuffer()
        buf.add_tick("WAKMRV", 1.45, datetime(2024, 1, 1, 10, 0, 0))
        buf.add_tick("WAKMRV", 1.46, datetime(2024, 1, 1, 10, 0, 30))
        # Move to next minute — should complete M1 candle
        completed = buf.add_tick("WAKMRV", 1.47, datetime(2024, 1, 1, 10, 1, 0))
        m1_candles = [c for c in completed if c["timeframe"] == "M1"]
        assert len(m1_candles) == 1
        assert m1_candles[0]["open_price"] == 1.45
        assert m1_candles[0]["close_price"] == 1.46
        assert m1_candles[0]["high_price"] == 1.46
        assert m1_candles[0]["low_price"] == 1.45
        assert m1_candles[0]["tick_count"] == 2

    def test_pair_filtered_independently(self):
        buf = main.CandleBuffer()
        buf.add_tick("WAKMRV", 1.45, datetime(2024, 1, 1, 10, 0, 0))
        buf.add_tick("MRVZAR", 14.5, datetime(2024, 1, 1, 10, 0, 0))
        # Advance WAKMRV only
        completed = buf.add_tick("WAKMRV", 1.47, datetime(2024, 1, 1, 10, 1, 0))
        pairs = {c["pair_name"] for c in completed}
        assert "WAKMRV" in pairs
        assert "MRVZAR" not in pairs

    def test_completed_candle_has_all_fields(self):
        buf = main.CandleBuffer()
        buf.add_tick("WAKMRV", 1.45, datetime(2024, 1, 1, 10, 0, 0))
        completed = buf.add_tick("WAKMRV", 1.47, datetime(2024, 1, 1, 10, 1, 0))
        if completed:
            c = completed[0]
            assert "ema_8" in c
            assert "ema_21" in c
            assert "atr_8" in c
            assert "atr_21" in c
            assert "bucket_time" in c

    def test_flush_all_returns_open_candles(self):
        buf = main.CandleBuffer()
        buf.add_tick("WAKMRV", 1.45, datetime(2024, 1, 1, 10, 0, 0))
        result = buf.flush_all()
        # Should have 3 candles (M1, M30, H1) for WAKMRV
        assert len(result) == 3
        timeframes = {c["timeframe"] for c in result}
        assert timeframes == {"M1", "M30", "H1"}


# ── ForexConsumer.parse_timestamp ─────────────────────────────────────────────
# Tests the original parse_timestamp method via a ForexConsumer instance.
# No DB/Kafka connections needed — method is pure string parsing.

class TestParseTimestamp:
    def setup_method(self):
        self.consumer = main.ForexConsumer()

    def test_parses_with_microseconds(self):
        result = self.consumer.parse_timestamp("2024-01-01 10:23:45.123456")
        assert result == datetime(2024, 1, 1, 10, 23, 45, 123456)

    def test_parses_without_microseconds(self):
        result = self.consumer.parse_timestamp("2024-01-01 10:23:45")
        assert result == datetime(2024, 1, 1, 10, 23, 45)

    def test_invalid_returns_datetime(self):
        result = self.consumer.parse_timestamp("not-a-date")
        assert isinstance(result, datetime)
