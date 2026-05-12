import json
import os
import psycopg2
from psycopg2.extras import execute_batch
from confluent_kafka import Consumer, KafkaError

# Configuration via environment variables for Docker portability
KAFKA_BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "localhost:19092")
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = os.getenv("DB_PORT", "15432")
DB_NAME = os.getenv("DB_NAME", "wtc_prod")
DB_USER = os.getenv("DB_USER", "postgres")
DB_PASS = os.getenv("DB_PASS", "postgres")

# The correct Redpanda topics (hyphens, not underscores)
TOPICS = ['cdr-data', 'cdr-voice']

def get_db_connection():
    return psycopg2.connect(
        host=DB_HOST,
        port=DB_PORT,
        database=DB_NAME,
        user=DB_USER,
        password=DB_PASS
    )

def run_consumer():
    consumer = Consumer({
        'bootstrap.servers': KAFKA_BOOTSTRAP,
        'group.id': 'cdr_persistence_group',
        'auto.offset.reset': 'earliest',
        'enable.auto.commit': False
    })
    
    consumer.subscribe(TOPICS)
    conn = get_db_connection()
    cursor = conn.cursor()
    
    print(f"Connected to Redpanda at {KAFKA_BOOTSTRAP} and PostgreSQL at {DB_HOST}")
    print(f"Listening to topics: {TOPICS}")

    data_batch = []
    voice_batch = []
    BATCH_SIZE = 1000

    try:
        while True:
            # Poll for messages
            msg = consumer.poll(1.0)
            
            if msg is None:
                continue
            if msg.error():
                if msg.error().code() == KafkaError._PARTITION_EOF:
                    continue
                else:
                    print(f"Consumer error: {msg.error()}")
                    continue

            # Parse the message
            topic = msg.topic()
            payload = json.loads(msg.value().decode('utf-8'))

            if topic == 'cdr-data':
                data_batch.append((
                    payload.get('msisdn'), payload.get('tower_id'),
                    payload.get('up_bytes'), payload.get('down_bytes'),
                    payload.get('data_type'), payload.get('ip_address'),
                    payload.get('website_url'), payload.get('event_datetime')
                ))
            elif topic == 'cdr-voice':
                voice_batch.append((
                    payload.get('msisdn'), payload.get('tower_id'),
                    payload.get('call_type'), payload.get('dest_nr'),
                    payload.get('call_duration_sec'), payload.get('start_time')
                ))

            # Process Data Batch
            if len(data_batch) >= BATCH_SIZE:
                execute_batch(cursor, """
                    INSERT INTO wtc_analytics.cdr_data 
                    (msisdn, tower_id, up_bytes, down_bytes, data_type, ip_address, website_url, event_datetime)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                """, data_batch)
                conn.commit()
                consumer.commit(asynchronous=False)
                print(f"Saved {len(data_batch)} CDR data records to PostgreSQL")
                data_batch.clear()

            # Process Voice Batch
            if len(voice_batch) >= BATCH_SIZE:
                execute_batch(cursor, """
                    INSERT INTO wtc_analytics.cdr_voice 
                    (msisdn, tower_id, call_type, dest_nr, call_duration_sec, start_time)
                    VALUES (%s, %s, %s, %s, %s, %s)
                """, voice_batch)
                conn.commit()
                consumer.commit(asynchronous=False)
                print(f"Saved {len(voice_batch)} CDR voice records to PostgreSQL")
                voice_batch.clear()

    except KeyboardInterrupt:
        print("Shutting down gracefully...")
    finally:
        # Flush any remaining items in the batches before shutting down
        if data_batch:
            execute_batch(cursor, "INSERT INTO wtc_analytics.cdr_data VALUES (%s, %s, %s, %s, %s, %s, %s, %s)", data_batch)
        if voice_batch:
            execute_batch(cursor, "INSERT INTO wtc_analytics.cdr_voice VALUES (%s, %s, %s, %s, %s, %s)", voice_batch)
        
        conn.commit()
        consumer.commit(asynchronous=False)
        cursor.close()
        conn.close()
        consumer.close()

if __name__ == "__main__":
    run_consumer()
