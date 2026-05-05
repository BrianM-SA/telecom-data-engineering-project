
import paramiko
import csv
import json
import os
from confluent_kafka import Producer
from io import StringIO

print("=" * 60)
print("TBD 1: CDR to Redpanda (SFTP -> Redpanda)")
print("=" * 60)

# Automatically switches between local testing and Docker
environment = 'dev' if os.getenv('USER', '') != '' else 'prod'

if environment == 'dev':
    KAFKA_SERVERS = 'localhost:19092,localhost:29092,localhost:39092'
    SFTP_HOST = 'localhost'
    SFTP_PORT = 10022
else:
    KAFKA_SERVERS = 'redpanda-0:9092,redpanda-1:9092,redpanda-2:9092'
    SFTP_HOST = 'sftp'
    SFTP_PORT = 22

print("\n[1] Connecting to SFTP server...")
ssh = paramiko.SSHClient()
ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
ssh.connect(
    hostname=SFTP_HOST,
    port=SFTP_PORT,
    username='cdr_data',
    password='password'
)
sftp = ssh.open_sftp()
print("    Connected to SFTP")

try:
    sftp.chdir('upload')
    print("    Changed directory to 'upload'")
except IOError:
    print("    'upload' directory not found, staying in root.")

print("\n[2] Reading CSV files from SFTP...")
files = sftp.listdir()
csv_files = [f for f in files if f.endswith('.csv')]
print(f"    Found {len(csv_files)} file(s): {csv_files}")

if not csv_files:
    print("    No files found. Creating test file...")
    test_content = """msisdn,tower_id,up_bytes,down_bytes,data_type,ip_address,website_url,event_datetime
27123456789,TOWER001,1024000,5120000,video,192.168.1.100,youtube.com,2024-01-01 10:00:00
27123456789,TOWER001,512000,2560000,web,192.168.1.101,google.com,2024-01-01 10:05:00"""

    with sftp.open('test.csv', 'w') as f:
        f.write(test_content)
    csv_files = ['test.csv']
    print("    Created test.csv")

print("\n[3] Connecting to Redpanda...")

def delivery_report(err, msg):
    if err is not None:
        print(f"    Message delivery failed: {err}")

try:
    producer = Producer({'bootstrap.servers': KAFKA_SERVERS})
    print("    Connected to Redpanda")
except Exception as e:
    print(f"    Redpanda not available: {e}")
    sftp.close()
    ssh.close()
    exit(1)

print("\n[4] Streaming CDR data to Redpanda topic 'cdr-topic'...")
total_messages = 0

for filename in csv_files:
    print(f"\n    Processing: {filename}")

    with sftp.open(filename, 'r') as f:
        content = f.read().decode('utf-8')

    reader = csv.DictReader(StringIO(content))
    count = 0

    for row in reader:
        # Convert to JSON and encode to bytes
        json_data = json.dumps(row).encode('utf-8')

        producer.produce(
            topic='cdr-topic',
            value=json_data,
            callback=delivery_report
        )
        producer.poll(0)  # Trigger any callbacks
        count += 1
        total_messages += 1

    # Wait for all messages in this file to be sent to Redpanda
    producer.flush()
    print(f"    Sent {count} messages to Redpanda")

    # Delete file from SFTP so we don't process it twice
    sftp.remove(filename)
    print(f"    Deleted {filename} from SFTP")

sftp.close()
ssh.close()

print(f"\n[5] COMPLETE: {total_messages} messages sent to Redpanda")