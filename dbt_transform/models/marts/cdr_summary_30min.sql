-- Mart model: 30-Minute CDR Summary
-- Aggregates voice and data separately to prevent row duplication, then joins them.

with voice_agg as (
    select
        date_trunc('minute', start_time) - (extract(minute from start_time)::int % 30) * interval '1 minute' as summary_datetime,
        msisdn,
        count(*) as total_calls,
        sum(call_duration_sec) as call_duration_seconds,
        round(sum(call_duration_sec) * 1.0 / 60, 4) as call_cost
    from {{ source('cdr_analytics', 'cdr_voice') }}
    group by 1, 2
),

data_agg as (
    select
        date_trunc('minute', event_datetime) - (extract(minute from event_datetime)::int % 30) * interval '1 minute' as summary_datetime,
        msisdn,
        sum(up_bytes + down_bytes) as total_bytes,
        round(sum(up_bytes + down_bytes) * 49.0 / 1073741824, 6) as data_cost
    from {{ source('cdr_analytics', 'cdr_data') }}
    group by 1, 2
)

select
    coalesce(v.summary_datetime, d.summary_datetime) as summary_datetime,
    coalesce(v.msisdn, d.msisdn) as msisdn,
    coalesce(v.total_calls, 0) as total_calls,
    coalesce(v.call_duration_seconds, 0) as call_duration_seconds,
    coalesce(d.total_bytes, 0) as total_bytes,
    coalesce(v.call_cost, 0.0) as call_cost,
    coalesce(d.data_cost, 0.0) as data_cost
from voice_agg v
full outer join data_agg d 
    on v.msisdn = d.msisdn 
    and v.summary_datetime = d.summary_datetime
