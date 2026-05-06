-- Mart model: Daily Forex Summary
-- Aggregates tick-level data into daily statistics per currency pair
-- Materialized as a TABLE for fast dashboard queries

select
    currency_pair,
    date(tick_timestamp) as trade_date,
    count(*) as total_ticks,
    round(avg(bid_price), 4) as avg_bid_price,
    round(avg(ask_price), 4) as avg_ask_price,
    round(avg(spread), 4) as avg_spread,
    round(min(bid_price), 4) as min_bid_price,
    round(max(bid_price), 4) as max_bid_price,
    min(tick_timestamp) as first_tick_at,
    max(tick_timestamp) as last_tick_at
from {{ ref('stg_forex_ticks') }}
group by currency_pair, date(tick_timestamp)
order by trade_date desc, currency_pair
