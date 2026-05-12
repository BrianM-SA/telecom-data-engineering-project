-- Mart model: Customer Running Balances
-- Phase 3: Joins customer_360 with mocked CDR usage and converts ZAR cost to WAK using forex_summary

with customers as (
    select * from {{ ref('customer_360') }}
),

usage_costs as (
    select * from {{ ref('stg_mock_cdr_usage') }}
),

-- Get the latest ZAR/WAK exchange rate (or USD/WAK as a proxy)
-- If the project uses a specific currency pair, we pick the latest available rate.
latest_forex as (
    select 
        avg_bid_price as exchange_rate
    from {{ ref('forex_summary') }}
    where currency_pair like '%WAK%'
    order by trade_date desc
    limit 1
)

select
    c.account_id,
    c.first_name,
    c.last_name,
    c.msisdn,
    c.email,
    c.city,
    coalesce(u.data_bytes_used, 0) as data_bytes_used,
    coalesce(u.voice_seconds_used, 0) as voice_seconds_used,
    coalesce(u.total_zar_billed, 0.0) as total_zar_billed,
    
    -- Convert ZAR to WAK using the latest rate. 
    -- If no rate is found in the summary, fallback to 1.5 for demonstration.
    round(
        cast(
            coalesce(u.total_zar_billed, 0.0) * coalesce((select exchange_rate from latest_forex), 1.5) 
            as numeric
        ), 2
    ) as running_balance_wak

from customers c
left join usage_costs u on c.msisdn = u.msisdn
