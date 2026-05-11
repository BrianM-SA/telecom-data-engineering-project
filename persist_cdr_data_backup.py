

from kafka import KafkaConsumer
import json
import psycopg2


consumer = KafkaConsumer(
    'cdr_data',      
    'cdr_voice',     
    bootstrap_servers='localhost:9092', 
    value_deserializer=lambda m: json.loads(m.decode('utf-8'))
)


conn = psycopg2.connect(
    host='localhost',
    database='wtc',
    user='postgres',
    password='postgres'
)
cursor = conn.cursor()


for message in consumer:
    data = message.value
    topic = message.topic
    
    if topic == 'cdr_data':
        
        cursor.execute("""
            INSERT INTO wtc_analytics.cdr_data 
            (msisdn, tower_id, up_bytes, down_bytes, data_type, 
             ip_address, website_url, event_datetime)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            data['msisdn'], 
            data['tower_id'],
            data['up_bytes'],
            data['down_bytes'],
            data['data_type'],
            data['ip_address'],
            data['website_url'],
            data['event_datetime']
        ))
        conn.commit()
        print(f"Saved CDR record for {data['msisdn']}")
    
    elif topic == 'cdr_voice':
        
        cursor.execute("""
            INSERT INTO wtc_analytics.cdr_voice 
            (msisdn, tower_id, call_type, dest_nr, call_duration_sec, start_time)
            VALUES (%s, %s, %s, %s, %s, %s)
        """, (
            data['msisdn'],
            data['tower_id'], 
            data['call_type'],
            data['dest_nr'],
            data['call_duration_sec'],
            data['start_time']
        ))
        conn.commit()
        print(f"Saved Voice record for {data['msisdn']}")
