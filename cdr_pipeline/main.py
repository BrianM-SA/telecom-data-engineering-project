"""
TBD1 - CDR SFTP to Redpanda
Polls SFTP server for new CDR CSV files and streams each row into Redpanda.

Topics produced:
    cdr-data  : rows from cdr_data_*.csv
    cdr-voice : rows from cdr_voice_*.csv

File naming convention (from cdr/main.py):
    cdr_data_YYYYMMDD_HHMMSS.csv
    cdr_voice_YYYYMMDD_HHMMSS.csv
"""

import csv
import json
import logging
import os
import sys
import time
from io import StringIO

import paramiko
from confluent_kafka import Producer
from dotenv import load_dotenv

# ── Shared logging ─────────────────────────────────────────────────────────────
sys.path.insert(0, os.path.join(os.path.dirname(__file__), "..", "shared"))
try:
    from logging_config import get_logger
    log = get_logger("tbd1_cdr_producer")
except ImportError:
    logging.basicConfig(
        level=logging.INFO,
        format='{"time":"%(asctime)s","level":"%(levelname)s","service":"tbd1_cdr_producer","message":"%(message)s"}',
        datefmt="%Y-%m-%dT%H:%M:%S",
    )
    log = logging.getLogger("tbd1_cdr_producer")

load_dotenv()

# ── Config ─────────────────────────────────────────────────────────────────────
SFTP_HOST       = os.getenv("SFTP_HOST", "localhost")
SFTP_PORT       = int(os.getenv("SFTP_PORT", 10022))
SFTP_USER       = os.getenv("SFTP_USER", "cdr_data")
SFTP_PASSWORD   = os.getenv("SFTP_PASSWORD", "password")
SFTP_PATH       = os.getenv("SFTP_PATH", "/home/cdr_data")

KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
POLL_INTERVAL   = int(os.getenv("POLL_INTERVAL_SEC", 5))
PROCESSED_LOG   = os.getenv("PROCESSED_LOG", "processed_files.txt")

TOPIC_CDR_DATA  = "cdr-data"
TOPIC_CDR_VOICE = "cdr-voice"

# Maps filename prefix → Redpanda topic
TOPIC_MAP = {
    "cdr_data_":  TOPIC_CDR_DATA,
    "cdr_voice_": TOPIC_CDR_VOICE,
}


# ── Processed file tracking ────────────────────────────────────────────────────

def load_processed() -> set:
    """Load the set of already-processed filenames from disk."""
    if not os.path.exists(PROCESSED_LOG):
        return set()
    with open(PROCESSED_LOG, "r") as f:
        return set(line.strip() for line in f if line.strip())


def mark_processed(filename: str):
    """Append a filename to the processed log so it is skipped on restart."""
    with open(PROCESSED_LOG, "a") as f:
        f.write(filename + "\n")


# ── SFTP helpers ───────────────────────────────────────────────────────────────

def get_sftp_client() -> tuple[paramiko.SFTPClient, paramiko.SSHClient]:
    ssh = paramiko.SSHClient()
    ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
    ssh.connect(
        hostname=SFTP_HOST,
        port=SFTP_PORT,
        username=SFTP_USER,
        password=SFTP_PASSWORD,
        disabled_algorithms={"keys": ["rsa-sha2-256", "rsa-sha2-512"]},
    )
    sftp = ssh.open_sftp()
    log.info(f"Connected to SFTP at {SFTP_HOST}:{SFTP_PORT}")
    return sftp, ssh


def list_new_files(sftp: paramiko.SFTPClient, processed: set) -> list[str]:
    try:
        # Use full path directly — no chdir needed
        all_files = sftp.listdir(SFTP_PATH)
    except Exception as e:
        log.error(f"Failed to list SFTP directory: {e}")
        return None

    new_files = [
        f for f in all_files
        if f.endswith(".csv")
        and f not in processed
        and any(f.startswith(prefix) for prefix in TOPIC_MAP)
    ]
    return sorted(new_files)


def read_remote_csv(sftp: paramiko.SFTPClient, filename: str) -> list[dict]:
    full_path = f"{SFTP_PATH}/{filename}"
    with sftp.open(full_path, "r") as f:
        content = f.read().decode("utf-8")
    rows = list(csv.DictReader(StringIO(content)))
    log.info(f"Read {len(rows)} rows from {full_path}")
    return rows


def get_topic(filename: str) -> str | None:
    """Resolve the Redpanda topic for a given filename, or None if unknown."""
    if not filename.endswith(".csv"):          # add this line
        return None
    for prefix, topic in TOPIC_MAP.items():
        if filename.startswith(prefix):
            return topic
    return None


# ── Kafka helpers ──────────────────────────────────────────────────────────────

def get_producer() -> Producer:
    """Create and return a Confluent Kafka producer."""
    config = {
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "client.id": "tbd1-cdr-producer",
        "acks": "all",
        "retries": 5,
        "retry.backoff.ms": 500,
    }
    producer = Producer(config)
    log.info(f"Kafka producer connected to {KAFKA_BOOTSTRAP}")
    return producer


def delivery_report(err, msg):
    """Callback fired once per produced message."""
    if err:
        log.error(
            f"Delivery failed topic={msg.topic()} "
            f"partition={msg.partition()} error={err}"
        )
    else:
        log.debug(
            f"Delivered topic={msg.topic()} "
            f"partition={msg.partition()} offset={msg.offset()}"
        )


def produce_rows(producer: Producer, topic: str, rows: list[dict], key_field: str = "msisdn") -> int:
    """
    Produce each row as a JSON message to the given topic.
    Uses msisdn as the message key so all records per subscriber
    land on the same partition — required for TBD3 aggregations.
    """
    produced = 0
    for row in rows:
        key = row.get(key_field, "unknown")
        producer.produce(
            topic=topic,
            key=str(key),
            value=json.dumps(row),
            on_delivery=delivery_report,
        )
        produced += 1
        # Poll every 1000 messages to drain the internal delivery queue
        if produced % 1000 == 0:
            producer.poll(0)
            log.info(f"Produced {produced} messages to {topic}")

    producer.flush()
    log.info(f"Flushed {produced} messages to topic='{topic}'")
    return produced


# ── Main polling loop ──────────────────────────────────────────────────────────

def run():
    log.info("TBD1 CDR Producer starting")
    processed = load_processed()
    sftp, ssh = get_sftp_client()
    producer = get_producer()

    try:
        while True:
            # Reconnect if connection dropped
            try:
                sftp.stat(SFTP_PATH)
            except Exception:
                log.warning("SFTP connection lost, reconnecting...")
                try:
                    sftp.close()
                    ssh.close()
                except Exception:
                    pass
                sftp, ssh = get_sftp_client()

            new_files = list_new_files(sftp, processed)

            if new_files is None:
                log.warning("SFTP connection lost, reconnecting...")
                try: sftp.close(); ssh.close()
                except: pass
                sftp, ssh = get_sftp_client()
                time.sleep(POLL_INTERVAL)
                continue

            if not new_files:
                log.info(f"No new files found. Sleeping {POLL_INTERVAL}s...")
                time.sleep(POLL_INTERVAL)
                continue

            log.info(f"Found {len(new_files)} new file(s): {new_files}")

            for filename in new_files:
                topic = get_topic(filename)
                if not topic:
                    log.warning(f"Skipping unknown file: {filename}")
                    continue
                try:
                    rows = read_remote_csv(sftp, filename)
                    count = produce_rows(producer, topic, rows)
                    mark_processed(filename)
                    processed.add(filename)
                    log.info(f"Completed {filename} -> {topic} ({count} messages)")
                except Exception as e:
                    log.error(f"Failed to process {filename}: {e}")

            time.sleep(POLL_INTERVAL)

    except KeyboardInterrupt:
        log.info("Shutdown signal received")
    finally:
        producer.flush()
        try:
            sftp.close()
            ssh.close()
        except Exception:
            pass
        log.info("TBD1 CDR Producer stopped")


if __name__ == "__main__":
    try:
        run()
    except Exception as e:
        log.error(f"Fatal error: {e}")
        sys.exit(1)
