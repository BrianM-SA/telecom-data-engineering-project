-- Create schema
CREATE SCHEMA IF NOT EXISTS wtc_analytics.prepared_layers;

-- 15-Minute Summary
DROP TABLE IF EXISTS wtc_analytics.prepared_layers.cdr_summary_15min;
CREATE TABLE wtc_analytics.prepared_layers.cdr_summary_15min AS
SELECT 
    DATE_TRUNC('minute', c.start_time) - (EXTRACT(MINUTE FROM c.start_time)::int % 15) * INTERVAL '1 minute' AS datetime,
    c.msisdn,
    COUNT(*) AS total_calls,
    SUM(c.call_duration_sec) AS call_duration_seconds,
    SUM(d.up_bytes + d.down_bytes) AS total_bytes,
    ROUND(SUM(c.call_duration_sec) * 1.0 / 60, 4) AS call_cost,
    ROUND(SUM(d.up_bytes + d.down_bytes) * 49.0 / 1073741824, 6) AS data_cost
FROM wtc_analytics.cdr_voice c
LEFT JOIN wtc_analytics.cdr_data d ON c.msisdn = d.msisdn 
    AND DATE_TRUNC('minute', c.start_time) = DATE_TRUNC('minute', d.event_datetime)
GROUP BY datetime, c.msisdn;

-- 30-Minute Summary  
DROP TABLE IF EXISTS wtc_analytics.prepared_layers.cdr_summary_30min;
CREATE TABLE wtc_analytics.prepared_layers.cdr_summary_30min AS
SELECT 
    DATE_TRUNC('minute', c.start_time) - (EXTRACT(MINUTE FROM c.start_time)::int % 30) * INTERVAL '1 minute' AS datetime,
    c.msisdn,
    COUNT(*) AS total_calls,
    SUM(c.call_duration_sec) AS call_duration_seconds,
    SUM(d.up_bytes + d.down_bytes) AS total_bytes,
    ROUND(SUM(c.call_duration_sec) * 1.0 / 60, 4) AS call_cost,
    ROUND(SUM(d.up_bytes + d.down_bytes) * 49.0 / 1073741824, 6) AS data_cost
FROM wtc_analytics.cdr_voice c
LEFT JOIN wtc_analytics.cdr_data d ON c.msisdn = d.msisdn
    AND DATE_TRUNC('minute', c.start_time) = DATE_TRUNC('minute', d.event_datetime)
GROUP BY datetime, c.msisdn;

-- 1-Hour Summary
DROP TABLE IF EXISTS wtc_analytics.prepared_layers.cdr_summary_1hour;
CREATE TABLE wtc_analytics.prepared_layers.cdr_summary_1hour AS
SELECT 
    DATE_TRUNC('hour', c.start_time) AS datetime,
    c.msisdn,
    COUNT(*) AS total_calls,
    SUM(c.call_duration_sec) AS call_duration_seconds,
    SUM(d.up_bytes + d.down_bytes) AS total_bytes,
    ROUND(SUM(c.call_duration_sec) * 1.0 / 60, 4) AS call_cost,
    ROUND(SUM(d.up_bytes + d.down_bytes) * 49.0 / 1073741824, 6) AS data_cost
FROM wtc_analytics.cdr_voice c
LEFT JOIN wtc_analytics.cdr_data d ON c.msisdn = d.msisdn
    AND DATE_TRUNC('hour', c.start_time) = DATE_TRUNC('hour', d.event_datetime)
GROUP BY datetime, c.msisdn;

-- Check if it worked
SELECT '15min' as summary, COUNT(*) as rows FROM wtc_analytics.prepared_layers.cdr_summary_15min
UNION ALL
SELECT '30min', COUNT(*) FROM wtc_analytics.prepared_layers.cdr_summary_30min
UNION ALL  
SELECT '1hour', COUNT(*) FROM wtc_analytics.prepared_layers.cdr_summary_1hour;