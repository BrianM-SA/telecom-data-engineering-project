-- Staging model: Clean and standardize raw CRM addresses
-- Source: crm_system.addresses (populated by CRM generator, captured via Debezium CDC)

select
    account_id,
    street_address,
    city,
    state as province,
    postal_code,
    country,
    modified_ts as last_modified_at
from {{ source('crm_system', 'addresses') }}
