"""
Unit tests for TBD1 - CDR SFTP to Redpanda
Run: python -m pytest tests/ -v
"""

import json
import os
import sys
import tempfile
from unittest.mock import MagicMock, patch, call

import pytest

sys.path.insert(0, os.path.join(os.path.dirname(__file__), ".."))
import main

# ── Sample CSV content matching cdr/main.py output ────────────────────────────

CDR_DATA_CSV = """msisdn,tower_id,up_bytes,down_bytes,data_type,ip_address,website_url,event_datetime
8299074722441,331,387293,503255,image,180.117.157.99,http://www.test.com/,2024-01-01 07:08:58.931684
7294793671162,23,456843,913774,application,166.127.248.138,http://www.test2.org/,2024-01-01 07:07:13.874354
2899744192310,1299,833638,902236,image,42.38.20.185,http://www.ware-test.com/,2024-01-01 07:06:44.213859
"""

CDR_VOICE_CSV = """msisdn,tower_id,call_type,dest_nr,call_duration_sec,start_time
7400335930643,341,video,5167013632133,912,2024-01-01 07:07:14.440913
1338980138929,438,voice,3246253508877,1302,2024-01-01 07:07:34.702927
"""


# ── Fixtures ───────────────────────────────────────────────────────────────────

@pytest.fixture
def mock_sftp():
    sftp = MagicMock()
    sftp.listdir.return_value = [
        "cdr_data_20240101_000086.csv",
        "cdr_voice_20240101_000086.csv",
        "cdr_data_20240101_001026.csv",
        "cdr_voice_20240101_001026.csv",
    ]
    return sftp


@pytest.fixture
def mock_producer():
    producer = MagicMock()
    producer.produce = MagicMock()
    producer.flush = MagicMock()
    producer.poll = MagicMock()
    return producer


@pytest.fixture
def tmp_processed_log(tmp_path):
    """Return a temp path for the processed files log."""
    return str(tmp_path / "processed_files.txt")


# ── Tests: processed file tracking ────────────────────────────────────────────

class TestProcessedFileTracking:
    def test_load_processed_empty_when_no_file(self, tmp_path):
        path = str(tmp_path / "processed.txt")
        result = main.load_processed.__wrapped__(path) if hasattr(main.load_processed, '__wrapped__') else self._load(path)
        # Call directly using the module function with monkeypatched constant
        original = main.PROCESSED_LOG
        main.PROCESSED_LOG = path
        result = main.load_processed()
        main.PROCESSED_LOG = original
        assert result == set()

    def test_load_processed_returns_previously_saved(self, tmp_path):
        log_file = tmp_path / "processed.txt"
        log_file.write_text("cdr_data_20240101_000086.csv\ncdr_voice_20240101_000086.csv\n")
        original = main.PROCESSED_LOG
        main.PROCESSED_LOG = str(log_file)
        result = main.load_processed()
        main.PROCESSED_LOG = original
        assert "cdr_data_20240101_000086.csv" in result
        assert "cdr_voice_20240101_000086.csv" in result

    def test_mark_processed_appends_to_file(self, tmp_path):
        log_file = str(tmp_path / "processed.txt")
        original = main.PROCESSED_LOG
        main.PROCESSED_LOG = log_file
        main.mark_processed("cdr_data_20240101_000086.csv")
        main.mark_processed("cdr_voice_20240101_000086.csv")
        main.PROCESSED_LOG = original
        with open(log_file) as f:
            lines = [l.strip() for l in f.readlines()]
        assert "cdr_data_20240101_000086.csv" in lines
        assert "cdr_voice_20240101_000086.csv" in lines

    def test_load_processed_ignores_blank_lines(self, tmp_path):
        log_file = tmp_path / "processed.txt"
        log_file.write_text("cdr_data_20240101_000086.csv\n\n\n")
        original = main.PROCESSED_LOG
        main.PROCESSED_LOG = str(log_file)
        result = main.load_processed()
        main.PROCESSED_LOG = original
        assert len(result) == 1

    def _load(self, path):
        if not os.path.exists(path):
            return set()
        with open(path) as f:
            return set(line.strip() for line in f if line.strip())


# ── Tests: topic resolution ────────────────────────────────────────────────────

class TestGetTopic:
    def test_cdr_data_file_maps_to_cdr_data_topic(self):
        assert main.get_topic("cdr_data_20240101_000086.csv") == "cdr-data"

    def test_cdr_voice_file_maps_to_cdr_voice_topic(self):
        assert main.get_topic("cdr_voice_20240101_000086.csv") == "cdr-voice"

    def test_unknown_file_returns_none(self):
        assert main.get_topic("random_file.csv") is None

    def test_non_csv_cdr_file_returns_none(self):
        assert main.get_topic("cdr_data_20240101_000086.txt") is None


# ── Tests: SFTP file listing ───────────────────────────────────────────────────

class TestListNewFiles:
    def test_returns_only_unprocessed_files(self, mock_sftp):
        processed = {"cdr_data_20240101_000086.csv", "cdr_voice_20240101_000086.csv"}
        result = main.list_new_files(mock_sftp, processed)
        assert "cdr_data_20240101_001026.csv" in result
        assert "cdr_voice_20240101_001026.csv" in result
        assert "cdr_data_20240101_000086.csv" not in result

    def test_returns_files_in_sorted_order(self, mock_sftp):
        result = main.list_new_files(mock_sftp, set())
        assert result == sorted(result)

    def test_skips_non_csv_files(self, mock_sftp):
        mock_sftp.listdir.return_value = [
            "cdr_data_20240101_000086.csv",
            "readme.txt",
            "cdr_voice_20240101_000086.log",
        ]
        result = main.list_new_files(mock_sftp, set())
        assert all(f.endswith(".csv") for f in result)

    def test_skips_unknown_prefixes(self, mock_sftp):
        mock_sftp.listdir.return_value = [
            "cdr_data_20240101_000086.csv",
            "unknown_file_20240101.csv",
        ]
        result = main.list_new_files(mock_sftp, set())
        assert "unknown_file_20240101.csv" not in result

    def test_returns_empty_on_sftp_error(self, mock_sftp):
        mock_sftp.listdir.side_effect = IOError("Connection lost")
        result = main.list_new_files(mock_sftp, set())
        assert result is None

    def test_returns_empty_when_all_processed(self, mock_sftp):
        processed = set(mock_sftp.listdir.return_value)
        result = main.list_new_files(mock_sftp, processed)
        assert result == []


# ── Tests: CSV reading ─────────────────────────────────────────────────────────

class TestReadRemoteCsv:
    def _make_sftp(self, content: str):
        mock_file = MagicMock()
        mock_file.read.return_value = content.encode("utf-8")
        sftp = MagicMock()
        sftp.open.return_value.__enter__ = MagicMock(return_value=mock_file)
        sftp.open.return_value.__exit__ = MagicMock(return_value=False)
        return sftp

    def test_parses_cdr_data_all_fields(self):
        sftp = self._make_sftp(CDR_DATA_CSV)
        rows = main.read_remote_csv(sftp, "cdr_data_20240101_000086.csv")
        assert len(rows) == 3
        expected = {"msisdn", "tower_id", "up_bytes", "down_bytes",
                    "data_type", "ip_address", "website_url", "event_datetime"}
        assert set(rows[0].keys()) == expected

    def test_parses_cdr_voice_all_fields(self):
        sftp = self._make_sftp(CDR_VOICE_CSV)
        rows = main.read_remote_csv(sftp, "cdr_voice_20240101_000086.csv")
        assert len(rows) == 2
        expected = {"msisdn", "tower_id", "call_type", "dest_nr",
                    "call_duration_sec", "start_time"}
        assert set(rows[0].keys()) == expected

    def test_cdr_data_values_are_correct(self):
        sftp = self._make_sftp(CDR_DATA_CSV)
        rows = main.read_remote_csv(sftp, "cdr_data_20240101_000086.csv")
        assert rows[0]["msisdn"] == "8299074722441"
        assert rows[0]["data_type"] == "image"
        assert rows[0]["tower_id"] == "331"

    def test_cdr_voice_values_are_correct(self):
        sftp = self._make_sftp(CDR_VOICE_CSV)
        rows = main.read_remote_csv(sftp, "cdr_voice_20240101_000086.csv")
        assert rows[0]["msisdn"] == "7400335930643"
        assert rows[0]["call_type"] == "video"
        assert rows[0]["call_duration_sec"] == "912"


# ── Tests: Kafka producing ─────────────────────────────────────────────────────

class TestProduceRows:
    def test_produces_correct_count(self, mock_producer):
        rows = [{"msisdn": "111"}, {"msisdn": "222"}, {"msisdn": "333"}]
        count = main.produce_rows(mock_producer, "cdr-data", rows)
        assert count == 3
        assert mock_producer.produce.call_count == 3

    def test_uses_msisdn_as_partition_key(self, mock_producer):
        rows = [{"msisdn": "8299074722441", "data_type": "image"}]
        main.produce_rows(mock_producer, "cdr-data", rows)
        kwargs = mock_producer.produce.call_args.kwargs
        assert kwargs["key"] == "8299074722441"

    def test_value_is_valid_json(self, mock_producer):
        rows = [{"msisdn": "123", "data_type": "video", "up_bytes": "1024"}]
        main.produce_rows(mock_producer, "cdr-data", rows)
        kwargs = mock_producer.produce.call_args.kwargs
        parsed = json.loads(kwargs["value"])
        assert parsed["msisdn"] == "123"
        assert parsed["data_type"] == "video"

    def test_correct_topic_used(self, mock_producer):
        rows = [{"msisdn": "111"}]
        main.produce_rows(mock_producer, "cdr-voice", rows)
        kwargs = mock_producer.produce.call_args.kwargs
        assert kwargs["topic"] == "cdr-voice"

    def test_flush_always_called(self, mock_producer):
        main.produce_rows(mock_producer, "cdr-data", [{"msisdn": "111"}])
        mock_producer.flush.assert_called_once()

    def test_empty_rows_returns_zero(self, mock_producer):
        count = main.produce_rows(mock_producer, "cdr-data", [])
        assert count == 0
        mock_producer.produce.assert_not_called()
        mock_producer.flush.assert_called_once()

    def test_polls_every_1000_messages(self, mock_producer):
        rows = [{"msisdn": str(i)} for i in range(2500)]
        main.produce_rows(mock_producer, "cdr-data", rows)
        assert mock_producer.poll.call_count == 2

    def test_missing_msisdn_uses_unknown_key(self, mock_producer):
        rows = [{"tower_id": "331", "data_type": "image"}]
        main.produce_rows(mock_producer, "cdr-data", rows)
        kwargs = mock_producer.produce.call_args.kwargs
        assert kwargs["key"] == "unknown"
