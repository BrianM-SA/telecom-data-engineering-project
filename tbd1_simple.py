import subprocess
import csv
import psycopg2
from io import StringIO

print("=" * 50)
print("TBD 1: CDR to PostgreSQL")
print("=" * 50)

print("\nStep 1: Reading files from SFTP")
result = subprocess.run(
    ['docker', 'exec', 'sftp', 'ls', '/home/cdr_data/'],
    capture_output=True, text=True
)

files = [f for f in result.stdout.split() if f.endswith('.csv')]
print("Found files:", files)

if not files:
    print("No files found. Creating test file...")
    subprocess.run(['docker', 'exec', 'sftp', 'sh', '-c', 
        'echo "msisdn,tower_id,up_bytes,down_bytes,data_type,ip_address,website_url,event_datetime\n27123456789,TOWER001,1024000,5120000,video,192.168.1.100,youtube.com,2024-01-01 10:00:00\n27123456789,TOWER001,512000,2560000,web,192.168.1.101,google.com,2024-01-01 10:05:00" > /home/cdr_data/test.csv'])
    files = ['test.csv']

print("\nStep 2: Connecting to PostgreSQL")
conn = psycopg2.connect(
    host="localhost",
    port=15432,
    database="postgres",
    user="postgres",
    password="postgres"
)
cursor = conn.cursor()

cursor.execute("CREATE SCHEMA IF NOT EXISTS wtc_analytics")
cursor.execute("""
    CREATE TABLE IF NOT EXISTS wtc_analytics.cdr_data (
        id SERIAL PRIMARY KEY,
        msisdn VARCHAR(20),
        tower_id VARCHAR(20),
        up_bytes BIGINT,
        down_bytes BIGINT,
        data_type VARCHAR(20),
        ip_address VARCHAR(50),
        website_url VARCHAR(200),
        event_datetime VARCHAR(50)
    )
""")
conn.commit()
print("PostgreSQL table ready")

total_rows = 0
for filename in files:
    print("\nProcessing:", filename)
    
    read_result = subprocess.run(
        ['docker', 'exec', 'sftp', 'cat', f'/home/cdr_data/{filename}'],
        capture_output=True, text=True
    )
    
    reader = csv.DictReader(StringIO(read_result.stdout))
    rows_inserted = 0
    
    for row in reader:
        cursor.execute("""
            INSERT INTO wtc_analytics.cdr_data 
            (msisdn, tower_id, up_bytes, down_bytes, data_type, ip_address, website_url, event_datetime)
            VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
        """, (
            row['msisdn'],
            row['tower_id'],
            row['up_bytes'],
            row['down_bytes'],
            row['data_type'],
            row['ip_address'],
            row['website_url'],
            row['event_datetime']
        ))
        rows_inserted = rows_inserted + 1
        total_rows = total_rows + 1
    
    conn.commit()
    print("Inserted", rows_inserted, "rows")
    
    subprocess.run(['docker', 'exec', 'sftp', 'rm', f'/home/cdr_data/{filename}'])
    print("Deleted", filename)

print("\nResults in PostgreSQL:")
cursor.execute("SELECT msisdn, data_type, up_bytes, down_bytes FROM wtc_analytics.cdr_data")
results = cursor.fetchall()
for row in results:
    print(row[0], row[1], row[2], row[3])

cursor.close()
conn.close()

print("\nDone! Total rows:", total_rows)
print("=" * 50)
