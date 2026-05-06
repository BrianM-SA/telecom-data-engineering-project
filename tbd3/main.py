"""
TBD3 - CDR Stream Processor
Consumes cdr-data and cdr-voice topics from Redpanda,
aggregates usage per MSISDN per day, and writes to ScyllaDB HVS.

Costs (fixed rates, refactor later to use live forex tick):
    Voice: 1 ZAR/minute, billed per second
    Data:  49 ZAR/GB, billed per byte

Currency conversion (fixed):
    1 ZAR = 0.71 WAK  (MRVZAR mid rate approximation)
"""

import json
import logging
import os
import sys
from datetime import datetime, date
from decimal import Decimal

from cassandra.cluster import Cluster
from cassandra.policies import RoundRobinPolicy
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv

# ── Shared logging ─────────────────────────────────────────────────────────────
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "shared"))
try:
    from logging_config import get_logger
    log = get_logger("tbd3_stream_processor")
except ImportError:
    logging.basicConfig(
        level=logging.INFO,
        format='{"time":"%(asctime)s","level":"%(levelname)s","service":"tbd3_stream_processor","message":"%(message)s"}',
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    log = logging.getLogger("tbd3_stream_processor")

load_dotenv()

# ── Config ─────────────────────────────────────────────────────────────────────
KAFKA_BOOTSTRAP   = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
KAFKA_GROUP_ID    = os.getenv("KAFKA_GROUP_ID", "tbd3-stream-processor")
TOPIC_CDR_DATA    = "cdr-data"
TOPIC_CDR_VOICE   = "cdr-voice"

SCYLLA_HOST       = os.getenv("SCYLLA_HOST", "localhost")
SCYLLA_PORT       = int(os.getenv("SCYLLA_PORT", 9042))
SCYLLA_KEYSPACE   = os.getenv("SCYLLA_KEYSPACE", "wtc_hvs")

# Fixed forex rates (ZAR → WAK)
# MRVZAR ~1.45 mid → WAK/ZAR = 1/1.45 ≈ 0.69
ZAR_TO_WAK        = Decimal(os.getenv("ZAR_TO_WAK", "0.69"))

# Cost rates
VOICE_ZAR_PER_MIN = Decimal("1.0")   # 1 ZAR/minute billed per second
DATA_ZAR_PER_GB   = Decimal("49.0")  # 49 ZAR/GB billed per byte
BYTES_PER_GB      = Decimal("1073741824")

COMMIT_EVERY      = int(os.getenv("COMMIT_EVERY", 500))  # commit offset every N messages


# ── ScyllaDB connection ────────────────────────────────────────────────────────

def get_scylla_session():
    cluster = Cluster(
        [SCYLLA_HOST],
        port=SCYLLA_PORT,
        load_balancing_policy=RoundRobinPolicy(),
        protocol_version=4,
    )
    session = cluster.connect(SCYLLA_KEYSPACE)
    log.info(f"Connected to ScyllaDB at {SCYLLA_HOST}:{SCYLLA_PORT} keyspace={SCYLLA_KEYSPACE}")
    return session, cluster


def prepare_statements(session):
    """Prepare CQL counter UPDATE statements for both tables.

    ScyllaDB COUNTER columns require:
      UPDATE tbl SET counter_col = counter_col + ? WHERE pk = ?
    Counter tables cannot have non-counter non-PK columns, so cost is stored
    as micro-units (value * 1_000_000) to preserve 6 decimal places as integers.
    """

    data_upsert = session.prepare("""
        UPDATE data_usage_daily
        SET
            total_up_bytes   = total_up_bytes   + ?,
            total_down_bytes = total_down_bytes + ?,
            total_bytes      = total_bytes      + ?,
            cost_zar_micro   = cost_zar_micro   + ?,
            cost_wak_micro   = cost_wak_micro   + ?,
            record_count     = record_count     + ?
        WHERE msisdn = ? AND summary_date = ? AND usage_type = ?
    """)

    voice_upsert = session.prepare("""
        UPDATE voice_usage_daily
        SET
            total_duration_sec = total_duration_sec + ?,
            cost_zar_micro     = cost_zar_micro     + ?,
            cost_wak_micro     = cost_wak_micro     + ?,
            record_count       = record_count       + ?
        WHERE msisdn = ? AND summary_date = ? AND call_type = ?
    """)

    return data_upsert, voice_upsert


# ── Cost calculations ──────────────────────────────────────────────────────────

def calc_data_cost(up_bytes: int, down_bytes: int) -> tuple[Decimal, Decimal]:
    """Return (cost_zar, cost_wak) for a data CDR record."""
    total = Decimal(up_bytes + down_bytes)
    cost_zar = (total / BYTES_PER_GB) * DATA_ZAR_PER_GB
    cost_wak = cost_zar * ZAR_TO_WAK
    return cost_zar, cost_wak


def calc_voice_cost(duration_sec: int) -> tuple[Decimal, Decimal]:
    """Return (cost_zar, cost_wak) for a voice CDR record."""
    cost_zar = (Decimal(duration_sec) / Decimal("60")) * VOICE_ZAR_PER_MIN
    cost_wak = cost_zar * ZAR_TO_WAK
    return cost_zar, cost_wak


def extract_date(datetime_str: str) -> date:
    """Parse event datetime string and return the date component."""
    try:
        return datetime.fromisoformat(datetime_str).date()
    except (ValueError, TypeError):
        return datetime.utcnow().date()


# ── Message processors ─────────────────────────────────────────────────────────

def process_cdr_data(session, stmt, msg_value: dict):
    """Process one cdr-data record and upsert into data_usage_daily."""
    msisdn     = msg_value.get("msisdn", "unknown")
    usage_type = msg_value.get("data_type", "unknown")
    up_bytes   = int(msg_value.get("up_bytes", 0))
    down_bytes = int(msg_value.get("down_bytes", 0))
    event_dt   = msg_value.get("event_datetime", "")
    summary_date = extract_date(event_dt)
    cost_zar, cost_wak = calc_data_cost(up_bytes, down_bytes)

    # Store cost as micro-units (multiply by 1_000_000) so counter columns hold integers
    cost_zar_micro = int(cost_zar * 1_000_000)
    cost_wak_micro = int(cost_wak * 1_000_000)

    session.execute(stmt, (
        up_bytes,                   # total_up_bytes delta
        down_bytes,                 # total_down_bytes delta
        up_bytes + down_bytes,      # total_bytes delta
        cost_zar_micro,
        cost_wak_micro,
        1,                          # record_count delta
        msisdn,
        summary_date,
        usage_type,
    ))


def process_cdr_voice(session, stmt, msg_value: dict):
    """Process one cdr-voice record and upsert into voice_usage_daily."""
    msisdn      = msg_value.get("msisdn", "unknown")
    call_type   = msg_value.get("call_type", "unknown")
    duration    = int(msg_value.get("call_duration_sec", 0))
    start_time  = msg_value.get("start_time", "")
    summary_date = extract_date(start_time)
    cost_zar, cost_wak = calc_voice_cost(duration)

    cost_zar_micro = int(cost_zar * 1_000_000)
    cost_wak_micro = int(cost_wak * 1_000_000)

    session.execute(stmt, (
        duration,                   # total_duration_sec delta
        cost_zar_micro,
        cost_wak_micro,
        1,                          # record_count delta
        msisdn,
        summary_date,
        call_type,
    ))


# ── Kafka consumer ─────────────────────────────────────────────────────────────

def get_consumer() -> Consumer:
    consumer = Consumer({
        "bootstrap.servers":        KAFKA_BOOTSTRAP,
        "group.id":                 KAFKA_GROUP_ID,
        "auto.offset.reset":        "earliest",
        "enable.auto.commit":       False,
        "max.poll.interval.ms":     600000,   # 10 min — gives ScyllaDB time to recover
        "session.timeout.ms":       60000,    # 60s session timeout
        "heartbeat.interval.ms":    10000,    # heartbeat every 10s
        "fetch.max.bytes":          5242880,  # 5MB per fetch
    })
    consumer.subscribe([TOPIC_CDR_DATA, TOPIC_CDR_VOICE])
    log.info(f"Kafka consumer connected group={KAFKA_GROUP_ID} topics=[{TOPIC_CDR_DATA}, {TOPIC_CDR_VOICE}]")
    return consumer


# ── Main processing loop ───────────────────────────────────────────────────────

def run():
    log.info("TBD3 Stream Processor starting")
    log.info(f"KAFKA={KAFKA_BOOTSTRAP} SCYLLA={SCYLLA_HOST}:{SCYLLA_PORT}")
    log.info(f"Rates: voice={VOICE_ZAR_PER_MIN} ZAR/min | data={DATA_ZAR_PER_GB} ZAR/GB | ZAR→WAK={ZAR_TO_WAK}")

    session, cluster = get_scylla_session()
    # Increase ScyllaDB write timeout to handle bursts
    session.default_timeout = 60.0

    data_stmt, voice_stmt = prepare_statements(session)
    consumer = get_consumer()

    processed = 0
    errors = 0

    try:
        while True:
            # consume() returns a batch — keeps poll loop responsive
            messages = consumer.consume(num_messages=100, timeout=1.0)

            if not messages:
                continue

            for msg in messages:
                if msg.error():
                    if msg.error().code() == KafkaError._PARTITION_EOF:
                        pass  # normal at end of partition
                    else:
                        log.error(f"Consumer error: {msg.error()}")
                        errors += 1
                    continue

                try:
                    value = json.loads(msg.value().decode("utf-8"))
                    topic = msg.topic()

                    if topic == TOPIC_CDR_DATA:
                        process_cdr_data(session, data_stmt, value)
                    elif topic == TOPIC_CDR_VOICE:
                        process_cdr_voice(session, voice_stmt, value)

                    processed += 1

                except Exception as e:
                    log.error(f"Failed to process message from {msg.topic()}: {e} | value={msg.value()}")
                    errors += 1

            # Commit offsets after each batch
            if processed % COMMIT_EVERY == 0 and processed > 0:
                consumer.commit(asynchronous=False)
                log.info(f"Processed {processed} messages (errors={errors})")

    except KeyboardInterrupt:
        log.info("Shutdown signal received")
    finally:
        try:
            consumer.commit(asynchronous=False)
        except Exception:
            pass
        consumer.close()
        cluster.shutdown()
        log.info(f"TBD3 stopped. total_processed={processed} total_errors={errors}")


if __name__ == "__main__":
    try:
        run()
    except Exception as e:
        log.error(f"Fatal error: {e}")
        sys.exit(1)
