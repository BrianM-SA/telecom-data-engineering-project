#!/bin/bash
psql -U postgres -d postgres -c "CREATE DATABASE wtc_prod;";
psql -U postgres -d wtc_prod -c "CREATE SCHEMA crm_system;";
psql -U postgres -d wtc_prod -c "CREATE TABLE IF NOT EXISTS crm_system.accounts (account_id INTEGER PRIMARY KEY, owner_name VARCHAR(100), email VARCHAR(100), phone_number VARCHAR(100), modified_ts TIMESTAMP);";
psql -U postgres -d wtc_prod -c "CREATE TABLE IF NOT EXISTS crm_system.addresses (account_id INTEGER PRIMARY KEY, street_address VARCHAR(100), city VARCHAR(100), state VARCHAR(100), postal_code VARCHAR(100), country VARCHAR(100), modified_ts TIMESTAMP );";
psql -U postgres -d wtc_prod -c "CREATE TABLE IF NOT EXISTS crm_system.devices ( device_id INTEGER PRIMARY KEY, account_id INTEGER, device_name VARCHAR(100), device_type VARCHAR(100), device_os VARCHAR(100), modified_ts TIMESTAMP );";
psql -U postgres -d postgres -c "CREATE DATABASE wtc_analytics;";
psql -U postgres -d postgres -c "CREATE DATABASE airflow;";
psql -U postgres -d wtc_analytics -c "CREATE SCHEMA cdr_data;";
psql -U postgres -d wtc_analytics -c "CREATE SCHEMA crm_data;";
psql -U postgres -d wtc_analytics -c "CREATE SCHEMA forex_data;";
psql -U postgres -d wtc_analytics -c "CREATE SCHEMA prepared_layers;";
psql -U postgres -d postgres -c "CREATE SCHEMA airflow;";

# CDR tables for persistence (TBD6)
psql -U postgres -d wtc_analytics -c "CREATE TABLE IF NOT EXISTS cdr_data.cdr_data (
    id SERIAL PRIMARY KEY,
    msisdn VARCHAR(20),
    tower_id VARCHAR(50),
    up_bytes BIGINT,
    down_bytes BIGINT,
    data_type VARCHAR(50),
    ip_address VARCHAR(50),
    website_url VARCHAR(255),
    event_datetime TIMESTAMP
);";

psql -U postgres -d wtc_analytics -c "CREATE TABLE IF NOT EXISTS cdr_data.cdr_voice (
    id SERIAL PRIMARY KEY,
    msisdn VARCHAR(20),
    tower_id VARCHAR(50),
    call_type VARCHAR(20),
    dest_nr VARCHAR(20),
    call_duration_sec INTEGER,
    start_time TIMESTAMP
);";
