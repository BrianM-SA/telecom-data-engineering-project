import os
import json
import logging
from datetime import datetime
import time
from kafka import KafkaConsumer
from kafka.errors import KafkaError
import psycopg2
from psycopg2.extras import execute_batch
from psycopg2 import sql

# Configure logging
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(name)s - %(levelname)s - %(message)s',
    datefmt='%Y-%m-%d %H:%M:%S'
)
logger = logging.getLogger(__name__)
logging.getLogger('kafka').setLevel(level=logging.WARNING)

# Environment detection
environment = 'dev' if os.getenv('USER', '') != '' else 'prod'

# Configuration
if environment == 'dev':
    KAFKA_SERVERS = ['localhost:19092', 'localhost:29092', 'localhost:39092']
    TOPIC_NAME = 'tick-data-dev'
else:
    KAFKA_SERVERS = ['redpanda-0:9092', 'redpanda-1:9092', 'redpanda-2:9092']
    TOPIC_NAME = 'tick-data'

DB_CONFIG = {
    "host": os.getenv("DB_HOST", "postgres" if environment == 'prod' else "localhost"),
    "port": int(os.getenv("DB_PORT", 5432 if environment == 'prod' else 15432)),
    "dbname": os.getenv("DB_NAME", "wtc_analytics"),
    "user": os.getenv("DB_USER", "postgres"),
    "password": os.getenv("DB_PASSWORD", "postgres")
}

# Batch configuration
BATCH_SIZE = 1000
BATCH_TIMEOUT = 10  # seconds

class ForexConsumer:
    def __init__(self):
        self.kafka_consumer = None
        self.db_connection = None
        self.batch = []
        self.last_batch_time = time.time()
        self.total_messages = 0
        self.total_batches = 0
        
    def connect_kafka(self):
        """Connect to Kafka consumer"""
        try:
            self.kafka_consumer = KafkaConsumer(
                TOPIC_NAME,
                bootstrap_servers=KAFKA_SERVERS,
                group_id='forex-consumer-group',
                auto_offset_reset='earliest',
                enable_auto_commit=False,
                value_deserializer=lambda m: json.loads(m.decode('utf-8')),
                session_timeout_ms=30000,
                heartbeat_interval_ms=10000
            )
            logger.info(f"Connected to Kafka topic '{TOPIC_NAME}' with servers {KAFKA_SERVERS}")
            return True
        except Exception as e:
            logger.error(f"Failed to connect to Kafka: {e}")
            return False
    
    def connect_db(self):
        """Connect to PostgreSQL"""
        try:
            self.db_connection = psycopg2.connect(**DB_CONFIG)
            self.db_connection.autocommit = False
            logger.info(f"Connected to PostgreSQL: {DB_CONFIG['host']}:{DB_CONFIG['port']}/{DB_CONFIG['dbname']}")
            return True
        except psycopg2.Error as e:
            logger.error(f"Failed to connect to PostgreSQL: {e}")
            return False
    
    def create_table_if_not_exists(self):
        """Create forex_ticks table if it doesn't exist"""
        try:
            cursor = self.db_connection.cursor()
            
            # Create table with proper schema
            create_table_query = """
            CREATE TABLE IF NOT EXISTS forex_data.forex_ticks (
                id SERIAL PRIMARY KEY,
                pair_name VARCHAR(20) NOT NULL,
                bid_price NUMERIC(10, 4) NOT NULL,
                ask_price NUMERIC(10, 4) NOT NULL,
                spread NUMERIC(10, 4),
                tick_timestamp TIMESTAMP NOT NULL,
                created_at TIMESTAMP DEFAULT NOW(),
                CONSTRAINT unique_tick UNIQUE(pair_name, tick_timestamp)
            );
            
            CREATE INDEX IF NOT EXISTS idx_pair_name ON forex_data.forex_ticks(pair_name);
            CREATE INDEX IF NOT EXISTS idx_tick_timestamp ON forex_data.forex_ticks(tick_timestamp);
            CREATE INDEX IF NOT EXISTS idx_pair_timestamp ON forex_data.forex_ticks(pair_name, tick_timestamp);
            """
            
            cursor.execute(create_table_query)
            self.db_connection.commit()
            logger.info("Table 'forex_data.forex_ticks' is ready")
            cursor.close()
            return True
        except psycopg2.Error as e:
            logger.error(f"Error creating table: {e}")
            self.db_connection.rollback()
            return False
    
    def parse_timestamp(self, timestamp_str):
        """Parse timestamp from Kafka message"""
        try:
            # Handle format: "2024-01-01 00:00:00.123456"
            if '.' in timestamp_str:
                return datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S.%f")
            else:
                return datetime.strptime(timestamp_str, "%Y-%m-%d %H:%M:%S")
        except ValueError as e:
            logger.warning(f"Failed to parse timestamp '{timestamp_str}': {e}")
            return datetime.now()
    
    def write_batch_to_db(self):
        """Write accumulated batch to database"""
        if not self.batch:
            return True
        
        try:
            cursor = self.db_connection.cursor()
            
            # Prepare insert query
            insert_query = """
            INSERT INTO forex_data.forex_ticks 
            (pair_name, bid_price, ask_price, spread, tick_timestamp)
            VALUES (%s, %s, %s, %s, %s)
            ON CONFLICT (pair_name, tick_timestamp) DO NOTHING;
            """
            
            # Execute batch insert
            execute_batch(cursor, insert_query, self.batch, page_size=500)
            self.db_connection.commit()
            
            batch_count = len(self.batch)
            self.total_batches += 1
            logger.info(f"Batch #{self.total_batches}: Inserted {batch_count} records into forex_data.forex_ticks")
            
            cursor.close()
            self.batch = []
            self.last_batch_time = time.time()
            return True
        except psycopg2.Error as e:
            logger.error(f"Error writing batch to database: {e}")
            self.db_connection.rollback()
            return False
    
    def process_message(self, message):
        """Process a single Kafka message"""
        try:
            tick_data = message.value
            
            # Extract and parse fields
            pair_name = tick_data.get('pair_name', 'UNKNOWN')
            bid_price = float(tick_data.get('bid_price', 0))
            ask_price = float(tick_data.get('ask_price', 0))
            spread = float(tick_data.get('spread', 0))
            timestamp_str = tick_data.get('timestamp', '')
            tick_timestamp = self.parse_timestamp(timestamp_str)
            
            # Add to batch
            self.batch.append((pair_name, bid_price, ask_price, spread, tick_timestamp))
            self.total_messages += 1
            
            # Check if batch should be written
            current_time = time.time()
            should_flush = (len(self.batch) >= BATCH_SIZE) or \
                          (current_time - self.last_batch_time >= BATCH_TIMEOUT)
            
            if should_flush:
                success = self.write_batch_to_db()
                if not success:
                    return False
            
            # Log progress every 10,000 messages
            if self.total_messages % 10000 == 0:
                logger.info(f"Total messages processed: {self.total_messages}")
            
            return True
        except Exception as e:
            logger.error(f"Error processing message: {e}")
            return False
    
    def run(self):
        """Main consumer loop"""
        logger.info("Starting Forex Kafka Consumer...")
        
        # Connect to Kafka and Database
        if not self.connect_kafka():
            logger.error("Failed to connect to Kafka. Exiting.")
            return
        
        if not self.connect_db():
            logger.error("Failed to connect to database. Exiting.")
            if self.kafka_consumer:
                self.kafka_consumer.close()
            return
        
        # Create table
        if not self.create_table_if_not_exists():
            logger.error("Failed to create table. Exiting.")
            if self.kafka_consumer:
                self.kafka_consumer.close()
            if self.db_connection:
                self.db_connection.close()
            return
        
        logger.info("Forex Kafka Consumer ready. Listening for messages...")
        
        try:
            for message in self.kafka_consumer:
                # Process the message
                if not self.process_message(message):
                    logger.error("Error processing message, continuing...")
                    continue
                
                # Commit offset after successful processing
                self.kafka_consumer.commit()
                
        except KeyboardInterrupt:
            logger.info("Consumer interrupted by user")
        except KafkaError as e:
            logger.error(f"Kafka error: {e}")
        except Exception as e:
            logger.error(f"Unexpected error: {e}")
        finally:
            # Flush any remaining batch
            if self.batch:
                logger.info(f"Flushing final batch with {len(self.batch)} records...")
                self.write_batch_to_db()
            
            # Cleanup
            if self.kafka_consumer:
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
