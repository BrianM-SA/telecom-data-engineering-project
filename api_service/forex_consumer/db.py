import psycopg2
import logging

logger = logging.getLogger(__name__)

DB_CONFIG = {
    "host": "localhost",
    "port": 15432,
    "dbname": "wtc_analytics",
    "user": "postgres",
    "password": "postgres"
}

def get_connection():
    conn = psycopg2.connect(**DB_CONFIG)
    return conn

def create_table():
    conn = get_connection()
    cursor = conn.cursor()
    cursor.execute("""
        CREATE SCHEMA IF NOT EXISTS forex_data;
        CREATE TABLE IF NOT EXISTS forex_data.forex_ticks (
            id SERIAL PRIMARY KEY,
            pair_name VARCHAR(20),
            bid_price NUMERIC(10, 4),
            ask_price NUMERIC(10, 4),
            spread NUMERIC(10, 4),
            tick_timestamp TIMESTAMP,
            created_at TIMESTAMP DEFAULT NOW()
        );
    """)
    conn.commit()
    cursor.close()
    conn.close()
    logger.info("Table forex_data.forex_ticks is ready")

if __name__ == "__main__":
    logging.basicConfig(level=logging.INFO)
    print("Creating table...")
    create_table()
    print("Done! Table created successfully.")
