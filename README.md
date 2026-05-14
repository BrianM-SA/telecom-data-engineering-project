# Data Engineering Project 2024

See https://dev.curriculum.wethinkco.de/dataengineering/de-project/project-intro/ for instructions.

# Data Engineering Project 2024

## Project Startup Order

Follow the steps below in order.

---

# 0. Reset Environment

```bash
chmod +x ./reset-env.sh
./reset-env.sh
```

---

# 1. Start SFTP Service

```bash
sudo docker compose up sftp
```

This starts the SFTP server used for ingesting generated CDR files.

---

# 2. Run CDR Generator

Generate telecom CDR files and upload them into the SFTP volume.

```bash
cd ~/Documents/data-engineering-project-2024/cdr

pip install -r requirements.txt --break-system-packages

python3 main.py
```

Expected logs:

```text
Generating faker data...
Generated 2 cdr files...
```

---

# 3. Run CDR Pipeline (TBD1)

Consumes files from SFTP and publishes records into Redpanda/Kafka.

```bash
cd ~/Documents/data-engineering-project-2024/cdr_pipeline

chmod +x ./deploy.sh

./deploy.sh
```

Expected logs:

```text
Connected to SFTP at localhost:10022
Kafka producer connected to localhost:19092
```

---

# 4. Run Stream Processor (TBD3)

Consumes Kafka events and aggregates usage into ScyllaDB.

```bash
cd ~/Documents/data-engineering-project-2024/tbd3

chmod +x ./deploy.sh

./deploy.sh
```

Expected logs:

```text
Connected to ScyllaDB at localhost:9042
Kafka consumer connected
```

---

# 5. Verify Data in ScyllaDB

## Verify Data Usage Aggregates

```bash
sudo docker exec scylladb cqlsh -e "
SELECT msisdn, summary_date, usage_type, total_bytes, record_count
FROM wtc_hvs.data_usage_daily LIMIT 10;"
```

## Verify Voice Usage Aggregates

```bash
sudo docker exec scylladb cqlsh -e "
SELECT msisdn, summary_date, call_type, total_duration_sec, record_count, cost_zar_micro
FROM wtc_hvs.voice_usage_daily LIMIT 10;"
```

---

# 6. Run CDR API

Start the API service.

```bash
cd ./cdr_api

pip install -r requirements.txt --break-system-packages

python3 app.py
```

```bash
curl -s "http://localhost:5000/api/data_usage?msisdn=6653563910315&start_time=2024-01-01T00:00:00&end_time=2024-01-02T23:59:59" | jq
```

---

# Kafka / Redpanda Verification

## Check Kafka Topics

```bash
sudo docker exec redpanda-0 rpk topic describe cdr-data
```

```bash
sudo docker exec redpanda-0 rpk topic describe cdr-voice_records
```

## Verify Kafka Connectivity

```bash
sudo docker exec redpanda-0 rpk cluster info --brokers localhost:19092
```

---

# Verify SFTP Uploads

Confirm that files are arriving on SFTP.

```bash
sudo docker exec sftp ls /home/cdr_data/upload/ | head -20
```

Expected:

```text
cdr_data_20240101_001645.csv
cdr_voice_20240101_001645.csv
...
```

---

# PostgreSQL Forex Data Verification

## Connect to PostgreSQL

```bash
docker exec -it postgres psql -U postgres -d wtc_analytics
```

---

# Check Schemas

```sql
\dn
```

Expected schema:

```text
forex_data
```

---

# Check Tables

```sql
\dt forex_data.*
```

Expected tables:

```text
forex_ticks
ohlcv_m1
ohlcv_m30
ohlcv_h1
```

---

# View Latest Raw Forex Ticks

```sql
SELECT *
FROM forex_data.forex_ticks
ORDER BY event_time DESC
LIMIT 10;
```

---

# Check 1-Minute Candles

```sql
SELECT *
FROM forex_data.ohlcv_m1
ORDER BY bucket_time DESC
LIMIT 10;
```

Expected structure:

* symbol
* bucket_time
* open_price
* high_price
* low_price
* close_price
* volume
* tick_count

---

# Check 30-Minute Candles

```sql
SELECT *
FROM forex_data.ohlcv_m30
ORDER BY bucket_time DESC
LIMIT 10;
```

---

# Check 1-Hour Candles

```sql
SELECT *
FROM forex_data.ohlcv_h1
ORDER BY bucket_time DESC
LIMIT 10;
```

---

# Monitor Live Candle Creation

Run repeatedly:

```sql
SELECT
    symbol,
    bucket_time,
    open_price,
    high_price,
    low_price,
    close_price,
    volume
FROM forex_data.ohlcv_m1
ORDER BY bucket_time DESC
LIMIT 5;
```

You should see candles updating as new Kafka ticks arrive from Redpanda.

---

# Useful Debugging Queries

## Count Forex Tick Records

```sql
SELECT COUNT(*) FROM forex_data.forex_ticks;
```

## Count 1-Minute Candles

```sql
SELECT COUNT(*) FROM forex_data.ohlcv_m1;
```

## Count 30-Minute Candles

```sql
SELECT COUNT(*) FROM forex_data.ohlcv_m30;
```

## Count 1-Hour Candles

```sql
SELECT COUNT(*) FROM forex_data.ohlcv_h1;
```


## Kill Ports

Find the Process ID (PID):
```sudo lsof -i :5000```

Look for the number under the PID column in the output.  

# Kill the process  

Graceful termination:   
```bash
kill <PID>
```
Forceful termination:  
```bash
kill -9 <PID>
```

--- 



# Notes

* SFTP runs on port `10022`
* Kafka/Redpanda external broker runs on `localhost:19092`
* PostgreSQL exposed on `localhost:15432`
* ScyllaDB exposed on `localhost:9042`

---

