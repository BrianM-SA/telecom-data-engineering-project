-- Staging model: Clean and standardize raw CRM accounts
-- Source: crm_system.accounts (populated by CRM generator, captured via Debezium CDC)

select
    account_id,
    owner_name,
    email,
    phone_number as msisdn,
    modified_ts as last_modified_at
from {{ source('crm_system', 'accounts') }}
