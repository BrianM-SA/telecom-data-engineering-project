-- Staging model: Clean and standardize raw Forex tick data
-- Source: forex_data.forex_ticks (consumed from Redpanda by the Forex consumer)

select
    id as tick_id,
    pair_name as currency_pair,
    bid_price,
    ask_price,
    spread,
    tick_timestamp,
    created_at as ingested_at
from {{ source('forex_data', 'forex_ticks') }}
