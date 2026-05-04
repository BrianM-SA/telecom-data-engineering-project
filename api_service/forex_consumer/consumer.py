import json
import logging
from kafka import KafkaConsumer
from db import get_connection, create_table

logging.basicConfig(level=logging.INFO, format='%(asctime)s - %(levelname)s - %(message)s')
logger = logging.getLogger(__name__)

KAFKA_SERVERS = ['localhost:19092', 'localhost:29092', 'localhost:39092']
TOPIC_NAME = 'tick-data'

def save_tick(tick):
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        INSERT INTO forex_data.forex_ticks 
            (pair_name, bid_price, ask_price, spread, tick_timestamp)
        VALUES (%s, %s, %s, %s, %s)
    """, (
        tick['pair_name'],
        tick['bid_price'],
        tick['ask_price'],
        tick['spread'],
        tick['timestamp']
    ))
    conn.commit()
    cursor.close()
    conn.close()
    logger.info(f"Saved tick: {tick['pair_name']} bid={tick['bid_price']}")

def run():
    create_table()
    logger.info("Starting forex consumer...")
    
    consumer = KafkaConsumer(
        TOPIC_NAME,
        bootstrap_servers=KAFKA_SERVERS,
        value_deserializer=lambda m: json.loads(m.decode('utf-8')),
        auto_offset_reset='earliest',
        group_id='forex-consumer-group'
    )
    
    logger.info(f"Listening to topic: {TOPIC_NAME}")
    for message in consumer:
        tick = message.value
        save_tick(tick)

if __name__ == "__main__":
    run()
