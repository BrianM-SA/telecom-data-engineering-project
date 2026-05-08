-- Mart model: Customer 360 — A complete view of every customer
-- Joins accounts, addresses, and devices into one unified profile
-- Materialized as a TABLE for fast dashboard queries

select
    a.account_id,
    a.owner_name,
    a.email,
    a.msisdn,
    addr.street_address,
    addr.city,
    addr.province,
    addr.postal_code,
    d.device_name,
    d.device_type,
    d.device_os,
    a.last_modified_at
from {{ ref('stg_crm_accounts') }} a
left join {{ ref('stg_crm_addresses') }} addr
    on a.account_id = addr.account_id
left join {{ ref('stg_crm_devices') }} d
    on a.account_id = d.account_id
