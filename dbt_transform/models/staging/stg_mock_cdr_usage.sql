-- Staging model: Calculate ZAR costs from raw CDR usage
-- Source: mock_cdr_usage seed (mocking Phase 2 CDR persistence)

with raw_usage as (
    select * from {{ ref('mock_cdr_usage') }}
)

select
    msisdn,
    data_bytes_used,
    voice_seconds_used,
    -- Cost: Data is 49 ZAR per GB (1024^3 bytes). Voice is 1 ZAR per min (60 secs).
    (data_bytes_used * 49.0 / 1073741824.0) as data_cost_zar,
    (voice_seconds_used * 1.0 / 60.0) as voice_cost_zar,
    (data_bytes_used * 49.0 / 1073741824.0) + (voice_seconds_used * 1.0 / 60.0) as total_zar_billed
from raw_usage
