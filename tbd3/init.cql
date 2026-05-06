-- TBD4 - ScyllaDB High Velocity Store
-- Keyspace and table definitions for CDR usage summaries
-- Run via: cqlsh -f init.cql

-- Keyspace: replicated across all nodes
CREATE KEYSPACE IF NOT EXISTS wtc_hvs
    WITH replication = {
        'class': 'SimpleStrategy',
        'replication_factor': 1
    }
    AND durable_writes = true;

USE wtc_hvs;

-- ── Data usage summary per MSISDN per day ─────────────────────────────────────
-- Uses COUNTER columns so ScyllaDB handles atomic increments natively.
-- Counter tables cannot mix counter and non-counter columns (except PKs).
CREATE TABLE IF NOT EXISTS data_usage_daily (
    msisdn           TEXT,
    summary_date     DATE,
    usage_type       TEXT,
    total_up_bytes   COUNTER,
    total_down_bytes COUNTER,
    total_bytes      COUNTER,
    cost_zar_micro   COUNTER,   -- cost in micro-ZAR (ZAR * 1,000,000) to avoid floats
    cost_wak_micro   COUNTER,   -- cost in micro-WAK
    record_count     COUNTER,
    PRIMARY KEY ((msisdn, summary_date), usage_type)
) WITH CLUSTERING ORDER BY (usage_type ASC);

-- ── Voice usage summary per MSISDN per day ────────────────────────────────────
CREATE TABLE IF NOT EXISTS voice_usage_daily (
    msisdn             TEXT,
    summary_date       DATE,
    call_type          TEXT,
    total_duration_sec COUNTER,
    cost_zar_micro     COUNTER,
    cost_wak_micro     COUNTER,
    record_count       COUNTER,
    PRIMARY KEY ((msisdn, summary_date), call_type)
) WITH CLUSTERING ORDER BY (call_type ASC);
