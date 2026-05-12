import os
import json
import logging
from datetime import datetime
from collections import defaultdict
import time

# ── CHANGED: switched from kafka-python to confluent-kafka to match project stack
from confluent_kafka import Consumer, KafkaError
import psycopg2
from psycopg2.extras import execute_batch
from dotenv import load_dotenv

load_dotenv()

# Configure logging — kept original format
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)

# ── CHANGED: removed unreliable USER-based environment detection.
#    All config now comes from .env / environment variables.
KAFKA_SERVERS = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
# ── CHANGED: topic was 'tick-data-dev' in dev mode — corrected to match actual topic
TOPIC_NAME    = os.getenv("KAFKA_TOPIC", "tick-data")
KAFKA_GROUP   = os.getenv("KAFKA_GROUP_ID", "forex-consumer-group")

DB_CONFIG = {
    "host":     os.getenv("DB_HOST",     "localhost"),
    "port":     int(os.getenv("DB_PORT", 15432)),
    "dbname":   os.getenv("DB_NAME",     "wtc_analytics"),
    "user":     os.getenv("DB_USER",     "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres"),
}

BATCH_SIZE    = 1000
BATCH_TIMEOUT = 10  # seconds

# ── NEW: only process these pairs per spec
PAIRS = {"WAKMRV", "MRVZAR"}

# ── NEW: OHLCV timeframes in minutes
TIMEFRAMES = {"M1": 1, "M30": 30, "H1": 60}


# ════════════════════════════════════════════════════════════════════════════════
# NEW: EMA and ATR trackers for incremental calculation
# ════════════════════════════════════════════════════════════════════════════════

class EMATracker:
    """Incremental EMA. Seeds from SMA of first N candles then applies exponential decay."""

    def __init__(self, period: int):
        self.period = period
        self.k = 2 / (period + 1)
        self.value = None
        self._seed_buffer = []

    def update(self, price: float):
        if self.value is None:
            self._seed_buffer.append(price)
            if len(self._seed_buffer) >= self.period:
                self.value = sum(self._seed_buffer) / len(self._seed_buffer)
                self._seed_buffer = []
        else:
            self.value = price * self.k + self.value * (1 - self.k)
        return self.value


class ATRTracker:
    """Incremental ATR using EMA smoothing of true range."""

    def __init__(self, period: int):
        self.period = period
        self.k = 2 / (period + 1)
        self.value = None
        self._seed_buffer = []
        self._prev_close = None

    def update(self, high: float, low: float, close: float):
        if self._prev_close is None:
            tr = high - low
        else:
            tr = max(high - low, abs(high - self._prev_close), abs(low - self._prev_close))
        self._prev_close = close

        if self.value is None:
            self._seed_buffer.append(tr)
            if len(self._seed_buffer) >= self.period:
                self.value = sum(self._seed_buffer) / len(self._seed_buffer)
                self._seed_buffer = []
        else:
            self.value = tr * self.k + self.value * (1 - self.k)
        return self.value


# ════════════════════════════════════════════════════════════════════════════════
# NEW: In-memory candle buffer
# ════════════════════════════════════════════════════════════════════════════════

def bucket_time(ts: datetime, minutes: int) -> datetime:
    total = ts.hour * 60 + ts.minute
    floored = (total // minutes) * minutes
    return ts.replace(hour=floored // 60, minute=floored % 60, second=0, microsecond=0)


class CandleBuffer:
    """
    Accumulates ticks into OHLCV candles per (pair, timeframe).
    When a new bucket arrives the previous candle is finalised with
    EMA and ATR values and returned for DB insertion.
    """

    def __init__(self):
        self._candles = {}
        self._ema = {}
        self._atr = {}

    def _ema_tracker(self, pair, tf, period) -> EMATracker:
        key = (pair, tf, period)
        if key not in self._ema:
            self._ema[key] = EMATracker(period)
        return self._ema[key]

    def _atr_tracker(self, pair, tf, period) -> ATRTracker:
        key = (pair, tf, period)
        if key not in self._atr:
            self._atr[key] = ATRTracker(period)
        return self._atr[key]

    def add_tick(self, pair: str, mid: float, ts: datetime) -> list:
        completed = []
        for tf, minutes in TIMEFRAMES.items():
            bkt = bucket_time(ts, minutes)
            key = (pair, tf)
            c = self._candles.get(key)
            if c is None:
                self._candles[key] = {"bucket": bkt, "open": mid, "high": mid, "low": mid, "close": mid, "count": 1}
            elif c["bucket"] == bkt:
                c["high"]  = max(c["high"], mid)
                c["low"]   = min(c["low"], mid)
                c["close"] = mid
                c["count"] += 1
            else:
                completed.append(self._finalise(pair, tf, c))
                self._candles[key] = {"bucket": bkt, "open": mid, "high": mid, "low": mid, "close": mid, "count": 1}
        return completed

    def _finalise(self, pair, tf, c) -> dict:
        o, h, l, cl = c["open"], c["high"], c["low"], c["close"]
        return {
            "pair_name":   pair,
            "timeframe":   tf,
            "bucket_time": c["bucket"],
            "open_price":  o,
            "high_price":  h,
            "low_price":   l,
            "close_price": cl,
            "tick_count":  c["count"],
            "ema_8":       self._ema_tracker(pair, tf, 8).update(o),
            "ema_21":      self._ema_tracker(pair, tf, 21).update(o),
            "atr_8":       self._atr_tracker(pair, tf, 8).update(h, l, cl),
            "atr_21":      self._atr_tracker(pair, tf, 21).update(h, l, cl),
        }

    def flush_all(self) -> list:
        result = [self._finalise(pair, tf, c) for (pair, tf), c in self._candles.items()]
        self._candles.clear()
        return result


# ════════════════════════════════════════════════════════════════════════════════
# Original ForexConsumer class — modified minimally, additions clearly marked
# ════════════════════════════════════════════════════════════════════════════════

class ForexConsumer:
    def __init__(self):
        # ── original fields ────────────────────────────────────────────────────
        self.kafka_consumer  = None
        self.db_connection   = None
        self.batch           = []
        self.last_batch_time = time.time()
        self.total_messages  = 0
        self.total_batches   = 0
        # ── NEW ───────────────────────────────────────────────────────────────
        self.candle_buffer   = CandleBuffer()
        self.pending_candles = []

    def connect_kafka(self):
        # ── CHANGED: replaced KafkaConsumer (kafka-python) with confluent_kafka Consumer
        try:
            self.kafka_consumer = Consumer({
                "bootstrap.servers":     KAFKA_SERVERS,
                "group.id":              KAFKA_GROUP,
                "auto.offset.reset":     "earliest",
                "enable.auto.commit":    False,
                "max.poll.interval.ms":  600000,
                "session.timeout.ms":    60000,
                "heartbeat.interval.ms": 10000,
            })
            self.kafka_consumer.subscribe([TOPIC_NAME])
            logger.info(f"Connected to Kafka topic '{TOPIC_NAME}' on {KAFKA_SERVERS}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            return False

    def connect_db(self):
        # ── unchanged from original ────────────────────────────────────────────
        try:
            self.db_connection = psycopg2.connect(**DB_CONFIG)
            self.db_connection.autocommit = False
            logger.info(f"Connected to PostgreSQL: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
            return True
        except psycopg2.Error as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            return False

    def create_table_if_not_exists(self):
        # ── original tick table kept as-is ────────────────────────────────────
        # ── NEW: OHLCV tables added for M1/M30/H1
        try:
            cursor = self.db_connection.cursor()

            # Original raw tick table — unchanged
            cursor.execute("""
                CREATE SCHEMA IF NOT EXISTS forex_data;

                CREATE TABLE IF NOT EXISTS forex_data.forex_ticks (
                    id             SERIAL PRIMARY KEY,
                    pair_name      VARCHAR(20)    NOT NULL,
                    bid_price      NUMERIC(10, 4) NOT NULL,
                    ask_price      NUMERIC(10, 4) NOT NULL,
                    spread         NUMERIC(10, 4),
                    tick_timestamp TIMESTAMP      NOT NULL,
                    created_at     TIMESTAMP      DEFAULT NOW(),
                    CONSTRAINT unique_tick UNIQUE(pair_name, tick_timestamp)
                );
                CREATE INDEX IF NOT EXISTS idx_pair_name      ON forex_data.forex_ticks(pair_name);
                CREATE INDEX IF NOT EXISTS idx_tick_timestamp ON forex_data.forex_ticks(tick_timestamp);
                CREATE INDEX IF NOT EXISTS idx_pair_timestamp ON forex_data.forex_ticks(pair_name, tick_timestamp);
            """)

            # NEW: OHLCV summary tables with EMA/ATR columns
            for tf in TIMEFRAMES:
                cursor.execute(f"""
                    CREATE TABLE IF NOT EXISTS forex_data.ohlcv_{tf.lower()} (
                        id           BIGSERIAL PRIMARY KEY,
                        pair_name    VARCHAR(10)    NOT NULL,
                        bucket_time  TIMESTAMP      NOT NULL,
                        open_price   NUMERIC(12, 6) NOT NULL,
                        high_price   NUMERIC(12, 6) NOT NULL,
                        low_price    NUMERIC(12, 6) NOT NULL,
                        close_price  NUMERIC(12, 6) NOT NULL,
                        tick_count   INTEGER        NOT NULL DEFAULT 0,
                        ema_8        NUMERIC(12, 6),
                        ema_21       NUMERIC(12, 6),
                        atr_8        NUMERIC(12, 6),
                        atr_21       NUMERIC(12, 6),
                        created_at   TIMESTAMP      DEFAULT NOW(),
                        CONSTRAINT uq_{tf.lower()}_pair_bucket UNIQUE (pair_name, bucket_time)
                    );
                    CREATE INDEX IF NOT EXISTS idx_{tf.lower()}_pair_time
                        ON forex_data.ohlcv_{tf.lower()} (pair_name, bucket_time);
                """)

            self.db_connection.commit()
            logger.info("Tables forex_data.forex_ticks + ohlcv_m1/m30/h1 are ready")
            cursor.close()
            return True
        except psycopg2.Error as e:
            logger.error(f"Error creating table: {e}")
            self.db_connection.rollback()
            return False

    def parse_timestamp(self, timestamp_str):
        # ── unchanged from original ────────────────────────────────────────────
        try:
            if '.' in timestamp_str:
                return datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S.%f")
            else:
                return datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")
        except ValueError as e:
            logger.warning(f"Failed to parse timestamp '{timestamp_str}': {e}")
            return datetime.now()

    def write_batch_to_db(self):
        # ── unchanged from original ────────────────────────────────────────────
        if not self.batch:
            return True
        try:
            cursor = self.db_connection.cursor()
            insert_query = """
                INSERT INTO forex_data.forex_ticks
                    (pair_name, bid_price, ask_price, spread, tick_timestamp)
                VALUES (%s, %s, %s, %s, %s)
                ON CONFLICT (pair_name, tick_timestamp) DO NOTHING;
            """
            execute_batch(cursor, insert_query, self.batch, page_size=500)
            self.db_connection.commit()
            self.total_batches += 1
            logger.info(f"Batch #{self.total_batches}: Inserted {len(self.batch)} records into forex_data.forex_ticks")
            cursor.close()
            self.batch = []
            self.last_batch_time = time.time()
            return True
        except psycopg2.Error as e:
            logger.error(f"Error writing batch to database: {e}")
            self.db_connection.rollback()
            return False

    def write_candles_to_db(self):
        # ── NEW: flush completed OHLCV candles to their respective tables
        if not self.pending_candles:
            return
        by_tf = defaultdict(list)
        for c in self.pending_candles:
            by_tf[c["timeframe"]].append(c)
        try:
            with self.db_connection.cursor() as cur:
                for tf, rows in by_tf.items():
                    execute_batch(cur, f"""
                        INSERT INTO forex_data.ohlcv_{tf.lower()}
                            (pair_name, bucket_time, open_price, high_price, low_price,
                             close_price, tick_count, ema_8, ema_21, atr_8, atr_21)
                        VALUES (%(pair_name)s, %(bucket_time)s, %(open_price)s,
                                %(high_price)s, %(low_price)s, %(close_price)s,
                                %(tick_count)s, %(ema_8)s, %(ema_21)s, %(atr_8)s, %(atr_21)s)
                        ON CONFLICT (pair_name, bucket_time) DO UPDATE SET
                            high_price  = GREATEST(EXCLUDED.high_price,  forex_data.ohlcv_{tf.lower()}.high_price),
                            low_price   = LEAST(EXCLUDED.low_price,      forex_data.ohlcv_{tf.lower()}.low_price),
                            close_price = EXCLUDED.close_price,
                            tick_count  = EXCLUDED.tick_count,
                            ema_8       = EXCLUDED.ema_8,
                            ema_21      = EXCLUDED.ema_21,
                            atr_8       = EXCLUDED.atr_8,
                            atr_21      = EXCLUDED.atr_21;
                    """, rows, page_size=500)
            self.db_connection.commit()
            logger.info(f"Flushed {len(self.pending_candles)} OHLCV candles to DB")
            self.pending_candles = []
        except psycopg2.Error as e:
            logger.error(f"Error writing candles: {e}")
            self.db_connection.rollback()

    def process_message(self, tick_data: dict):
        # ── CHANGED: accepts pre-parsed dict (confluent-kafka uses .value(), not .value)
        try:
            pair_name  = tick_data.get('pair_name', 'UNKNOWN')
            bid_price  = float(tick_data.get('bid_price', 0))
            ask_price  = float(tick_data.get('ask_price', 0))
            spread     = float(tick_data.get('spread', 0))
            tick_ts    = self.parse_timestamp(tick_data.get('timestamp', ''))

            # Original: add to raw tick batch
            self.batch.append((pair_name, bid_price, ask_price, spread, tick_ts))
            self.total_messages += 1

            # NEW: feed into OHLCV candle buffer (only for specified pairs)
            if pair_name in PAIRS:
                mid = (bid_price + ask_price) / 2
                completed = self.candle_buffer.add_tick(pair_name, mid, tick_ts)
                self.pending_candles.extend(completed)

            # Original flush logic — unchanged
            current_time = time.time()
            should_flush = (len(self.batch) >= BATCH_SIZE) or \
                           (current_time - self.last_batch_time >= BATCH_TIMEOUT)
            if should_flush:
                if not self.write_batch_to_db():
                    return False
                # NEW: also flush OHLCV candles when raw batch flushes
                self.write_candles_to_db()

            if self.total_messages % 10000 == 0:
                logger.info(f"Total messages processed: {self.total_messages}")

            return True
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            return False

    def run(self):
        # ── CHANGED: poll loop uses confluent-kafka consume() batch API.
        #    Startup, shutdown and cleanup mirror the original structure.
        logger.info("Starting Forex Kafka Consumer...")

        if not self.connect_kafka():
            logger.error("Failed to connect to Kafka. Exiting.")
            return
        if not self.connect_db():
            logger.error("Failed to connect to database. Exiting.")
            self.kafka_consumer.close()
            return
        if not self.create_table_if_not_exists():
            logger.error("Failed to create tables. Exiting.")
            self.kafka_consumer.close()
            self.db_connection.close()
            return

        logger.info("Forex Kafka Consumer ready. Listening for messages...")

        try:
            while True:
                # ── CHANGED: consume() batch instead of iterating message-by-message
                messages = self.kafka_consumer.consume(num_messages=200, timeout=1.0)

                if not messages:
                    # Flush stale OHLCV candles on idle
                    if self.pending_candles:
                        self.write_candles_to_db()
                    continue

                for msg in messages:
                    if msg.error():
                        if msg.error().code() != KafkaError._PARTITION_EOF:
                            logger.error(f"Kafka error: {msg.error()}")
                        continue

                    tick_data = json.loads(msg.value().decode("utf-8"))
                    if not self.process_message(tick_data):
                        logger.error("Error processing message, continuing...")

                # ── CHANGED: commit after each batch (was per-message in original)
                self.kafka_consumer.commit(asynchronous=False)

        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
        finally:
            # Flush remaining raw ticks — original behaviour
            if self.batch:
                logger.info(f"Flushing final raw tick batch with {len(self.batch)} records...")
                self.write_batch_to_db()
            # NEW: flush remaining open OHLCV candles on shutdown
            final_candles = self.candle_buffer.flush_all()
            self.pending_candles.extend(final_candles)
            if self.pending_candles:
                logger.info(f"Flushing {len(self.pending_candles)} open OHLCV candles on shutdown...")
                self.write_candles_to_db()

            self.kafka_consumer.close()
            logger.info("Kafka consumer closed")
            if self.db_connection:
                self.db_connection.close()
                logger.info("Database connection closed")
            logger.info(f"Consumer stopped. Total messages: {self.total_messages}, Total batches: {self.total_batches}")


def main():
    consumer = ForexConsumer()
    consumer.run()


if __name__ == '__main__':
    main()