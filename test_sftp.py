import paramiko
import csv
from io import StringIO

print("=" * 50)
print("Testing SFTP Connectivity and CSV Reading")
print("=" * 50)

# Connect to SFTP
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
print("✓ Connected successfully!")

# Change to upload directory
upload = '/'
sftp.chdir(upload)
print(f"✓ Changed to directory: {upload}")

# List all files
print("\n[2] Listing files in SFTP...")
files = sftp.listdir()
print(f"Files found: {files}")

# Create a test CSV file if none exists
csv_files = [f for f in files if f.endswith('.csv')]
if not csv_files:
    print("\n[3] No CSV files found. Creating test.csv...")
    test_content = """msisdn,tower_id,up_bytes,down_bytes,data_type,ip_address,website_url,event_datetime
27123456789,TOWER001,1024000,5120000,video,192.168.1.100,youtube.com,2024-01-01 10:00:00
27123456789,TOWER001,512000,2560000,web,192.168.1.101,google.com,2024-01-01 10:05:00"""
    
    with sftp.open('test.csv', 'w') as f:
        f.write(test_content)
    print("✓ test.csv created successfully!")
    csv_files = ['test.csv']
else:
    print(f"\n[3] Found CSV files: {csv_files}")

# Read and parse the CSV file
print("\n[4] Reading and parsing CSV file...")
for filename in csv_files:
    print(f"\n--- Reading: {filename} ---")
    
    # Read the file
    with sftp.open(filename, 'r') as f:
        content = f.read().decode('utf-8')
    
    # Parse CSV
    reader = csv.DictReader(StringIO(content))
    
    # Display each row
    row_count = 0
    for row in reader:
        row_count += 1
        print(f"\nRow {row_count}:")
        print(f"  MSISDN: {row['msisdn']}")
        print(f"  Tower ID: {row['tower_id']}")
        print(f"  Upload Bytes: {row['up_bytes']}")
        print(f"  Download Bytes: {row['down_bytes']}")
        print(f"  Data Type: {row['data_type']}")
        print(f"  IP Address: {row['ip_address']}")
        print(f"  Website: {row['website_url']}")
        print(f"  Event Time: {row['event_datetime']}")
    
    print(f"\n✓ Total rows read: {row_count}")

# Clean up
sftp.close()
ssh.close()

print("\n" + "=" * 50)
print("✓ TEST COMPLETE! SFTP and CSV reading working correctly!")
print("=" * 50)

