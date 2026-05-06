"""
Unit tests for TBD3 - CDR Stream Processor
Run: python -m pytest tests/ -v
"""

import sys
import os
from datetime import date, datetime
from decimal import Decimal
from unittest.mock import MagicMock, patch, call

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import main


# ── Tests: Cost calculations ───────────────────────────────────────────────────

class TestCalcDataCost:
    def test_basic_data_cost(self):
        # 1 GB up + 1 GB down = 2 GB @ 49 ZAR/GB = 98 ZAR
        cost_zar, cost_wak = main.calc_data_cost(1073741824, 1073741824)
        assert cost_zar == pytest.approx(Decimal("98.0"), rel=Decimal("0.01"))

    def test_data_cost_wak_conversion(self):
        cost_zar, cost_wak = main.calc_data_cost(1073741824, 1073741824)
        expected_wak = cost_zar * main.ZAR_TO_WAK
        assert cost_wak == pytest.approx(expected_wak, rel=Decimal("0.001"))

    def test_zero_bytes_zero_cost(self):
        cost_zar, cost_wak = main.calc_data_cost(0, 0)
        assert cost_zar == Decimal("0")
        assert cost_wak == Decimal("0")

    def test_small_data_cost_billed_per_byte(self):
        # 1 byte should still have a non-zero cost
        cost_zar, _ = main.calc_data_cost(1, 0)
        assert cost_zar > Decimal("0")

    def test_half_gb_cost(self):
        half_gb = 1073741824 // 2
        cost_zar, _ = main.calc_data_cost(half_gb, 0)
        assert cost_zar == pytest.approx(Decimal("24.5"), rel=Decimal("0.01"))


class TestCalcVoiceCost:
    def test_one_minute_costs_one_zar(self):
        cost_zar, _ = main.calc_voice_cost(60)
        assert cost_zar == pytest.approx(Decimal("1.0"), rel=Decimal("0.001"))

    def test_one_second_billed(self):
        # 1 second = 1/60 ZAR
        cost_zar, _ = main.calc_voice_cost(1)
        assert cost_zar == pytest.approx(Decimal("1") / Decimal("60"), rel=Decimal("0.001"))

    def test_zero_duration_zero_cost(self):
        cost_zar, cost_wak = main.calc_voice_cost(0)
        assert cost_zar == Decimal("0")
        assert cost_wak == Decimal("0")

    def test_30_minutes_costs_30_zar(self):
        cost_zar, _ = main.calc_voice_cost(1800)
        assert cost_zar == pytest.approx(Decimal("30.0"), rel=Decimal("0.001"))

    def test_voice_wak_conversion(self):
        cost_zar, cost_wak = main.calc_voice_cost(60)
        expected_wak = cost_zar * main.ZAR_TO_WAK
        assert cost_wak == pytest.approx(expected_wak, rel=Decimal("0.001"))


# ── Tests: Date extraction ─────────────────────────────────────────────────────

class TestExtractDate:
    def test_parses_iso_datetime(self):
        result = main.extract_date("2024-01-01 07:08:58.931684")
        assert result == date(2024, 1, 1)

    def test_parses_date_only(self):
        result = main.extract_date("2024-03-15")
        assert result == date(2024, 3, 15)

    def test_invalid_string_returns_today(self):
        result = main.extract_date("not-a-date")
        assert isinstance(result, date)

    def test_empty_string_returns_today(self):
        result = main.extract_date("")
        assert isinstance(result, date)

    def test_none_returns_today(self):
        result = main.extract_date(None)
        assert isinstance(result, date)


# ── Tests: CDR data processing ─────────────────────────────────────────────────

class TestProcessCdrData:
    def test_executes_upsert_with_correct_values(self):
        session = MagicMock()
        stmt = MagicMock()
        msg = {
            "msisdn": "8299074722441",
            "data_type": "video",
            "up_bytes": "1000000",
            "down_bytes": "5000000",
            "event_datetime": "2024-01-01 07:08:58",
        }
        main.process_cdr_data(session, stmt, msg)
        session.execute.assert_called_once()
        args = session.execute.call_args[0][1]

        assert args[0] == 1000000             # up_bytes
        assert args[1] == 5000000             # down_bytes
        assert args[2] == 6000000             # total_bytes
        assert args[5] == 1                   # record_count
        assert args[6] == "8299074722441"     # msisdn
        assert args[7] == date(2024, 1, 1)   # summary_date
        assert args[8] == "video"             # usage_type

    def test_cost_is_nonzero_for_nonzero_bytes(self):
        session = MagicMock()
        stmt = MagicMock()
        msg = {
            "msisdn": "123",
            "data_type": "image",
            "up_bytes": "1073741824",
            "down_bytes": "0",
            "event_datetime": "2024-01-01 10:00:00",
        }
        main.process_cdr_data(session, stmt, msg)
        args = session.execute.call_args[0][1]
        cost_zar_micro = args[3]
        assert cost_zar_micro > 0

    def test_missing_fields_do_not_crash(self):
        session = MagicMock()
        stmt = MagicMock()
        main.process_cdr_data(session, stmt, {})
        session.execute.assert_called_once()


# ── Tests: CDR voice processing ────────────────────────────────────────────────

class TestProcessCdrVoice:
    def test_executes_upsert_with_correct_values(self):
        session = MagicMock()
        stmt = MagicMock()
        msg = {
            "msisdn": "7400335930643",
            "call_type": "video",
            "call_duration_sec": "912",
            "start_time": "2024-01-01 07:07:14",
        }
        main.process_cdr_voice(session, stmt, msg)
        session.execute.assert_called_once()
        args = session.execute.call_args[0][1]

        assert args[0] == 912                  # duration_sec
        assert args[3] == 1                    # record_count
        assert args[4] == "7400335930643"      # msisdn
        assert args[5] == date(2024, 1, 1)    # summary_date
        assert args[6] == "video"              # call_type

    def test_cost_calculated_for_duration(self):
        session = MagicMock()
        stmt = MagicMock()
        msg = {
            "msisdn": "123",
            "call_type": "voice",
            "call_duration_sec": "60",
            "start_time": "2024-01-01 10:00:00",
        }
        main.process_cdr_voice(session, stmt, msg)
        args = session.execute.call_args[0][1]
        cost_zar_micro = args[1]
        # 1 ZAR/min for 60 sec = 1.0 ZAR = 1_000_000 micro-ZAR
        assert cost_zar_micro == 1_000_000

    def test_missing_fields_do_not_crash(self):
        session = MagicMock()
        stmt = MagicMock()
        main.process_cdr_voice(session, stmt, {})
        session.execute.assert_called_once()
