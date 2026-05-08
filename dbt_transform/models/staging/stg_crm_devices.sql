-- Staging model: Clean and standardize raw CRM devices
-- Source: crm_system.devices (populated by CRM generator, captured via Debezium CDC)

select
    device_id,
    account_id,
    device_name,
    device_type,
    device_os,
    modified_ts as last_modified_at
from {{ source('crm_system', 'devices') }}
