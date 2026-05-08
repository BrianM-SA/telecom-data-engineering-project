# dbt Transformation Layer — WTC Telecom Analytics

This directory contains the **dbt (Data Build Tool)** project that transforms raw CRM and Forex data into clean, analytics-ready tables inside PostgreSQL.

## Architecture

```
Raw Data (PostgreSQL)              Staging Layer (Views)           Marts Layer (Tables)
─────────────────────              ─────────────────────           ────────────────────
crm_system.accounts       →       stg_crm_accounts        →       customer_360
crm_system.addresses      →       stg_crm_addresses       ↗
crm_system.devices        →       stg_crm_devices         ↗
forex_data.forex_ticks    →       stg_forex_ticks         →       forex_summary
```

- **Staging models** are materialized as **views** (lightweight, always up to date)
- **Mart models** are materialized as **tables** (persisted for fast dashboard queries)

## Prerequisites

- Python 3.10+
- Docker containers running (`docker compose up -d`)
- PostgreSQL accessible on `localhost:15432`

## Setup

```bash
# 1. Install dbt
pip install -r requirements.txt

# 2. Verify the database connection
dbt debug --profiles-dir .

# 3. Run all models (creates views and tables in the 'analytics' schema)
dbt run --profiles-dir .

# 4. Run data quality tests
dbt test --profiles-dir .

# 5. Generate documentation website
dbt docs generate --profiles-dir .
dbt docs serve --profiles-dir .
```

## Models

### Staging (`models/staging/`)

| Model | Source | Description |
|-------|--------|-------------|
| `stg_crm_accounts` | `crm_system.accounts` | Cleans account data, renames `phone_number` → `msisdn` |
| `stg_crm_addresses` | `crm_system.addresses` | Cleans address data, renames `state` → `province` |
| `stg_crm_devices` | `crm_system.devices` | Standardizes device records and timestamps |
| `stg_forex_ticks` | `forex_data.forex_ticks` | Cleans tick data, renames columns for clarity |

### Marts (`models/marts/`)

| Model | Description |
|-------|-------------|
| `customer_360` | Joins accounts + addresses + devices into a single customer profile |
| `forex_summary` | Aggregates tick data into daily statistics per currency pair |

## Testing

All models include schema tests defined in `schema.yml` files:

- **`not_null`** — Ensures critical columns are never empty
- **`unique`** — Ensures no duplicate records (e.g. `tick_id`)

Run tests with:
```bash
dbt test --profiles-dir .
```

## Author

Brian Mtsweni — WeThinkCode_ Data Engineering 2024
