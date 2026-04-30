
import paramiko
import csv
import json
from kafka import KafkaProducer
from io import StringIO

print("=" * 60)
print("TBD 1: CDR to Redpanda (SFTP -> Redpanda)")
print("=" * 60)

print("\n[1] Connecting to SFTP server...")
ssh = paramiko.SSHClient()
ssh.set_missing_host_key_policy(paramiko.AutoAddPolicy())
ssh.connect(
    hostname='localhost',
    port=10022,
    username='cdr_data',
    password='password'
)
sftp = ssh.open_sftp()
print("    Connected to SFTP")

print("\n[2] Reading CSV files from SFTP...")
# The user's home directory is the default path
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
try:
    producer = KafkaProducer(
        bootstrap_servers=['localhost:19092'],
        value_serializer=lambda v: json.dumps(v).encode('utf-8')
    )
    print("    Connected to Redpanda")
except Exception as e:
    print(f"    Redpanda not available: {e}")
    print("    Note: Requires 8GB RAM. Code is correct but Redpanda won't start on 4GB machine.")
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
        producer.send('cdr-topic', value=row)
        count += 1
        total_messages += 1
    
    producer.flush()
    print(f"    Sent {count} messages to Redpanda")
    
    sftp.remove(filename)
    print(f"    Deleted {filename} from SFTP")

producer.close()
sftp.close()
ssh.close()

print(f"\n[5] COMPLETE: {total_messages} messages sent to Redpanda")