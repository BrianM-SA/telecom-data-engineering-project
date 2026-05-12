# Architecture Diagrams — Data Engineering Project

## 1. High-Level System Architecture

```mermaid
graph TB
    subgraph Sources["Data Sources"]
        SFTP["SFTP Server<br/>(CDR CSV Files)"]
        CRM_GEN["CRM Generator<br/>(Customer Data)"]
        FOREX_GEN["Forex Generator<br/>(Tick Data)"]
    end

    subgraph Streaming["Message Broker — Redpanda Cluster"]
        RP0["redpanda-0"]
        RP1["redpanda-1"]
        RP2["redpanda-2"]
        T1(["cdr-data"])
        T2(["cdr-voice"])
        T3(["tick-data"])
        T4(["crm_server.*"])
    end

    subgraph Ingestion["Ingestion Layer"]
        TBD1["TBD1: CDR Producer<br/>(Nhlanzeko)"]
        DBZ["Debezium CDC<br/>(Brian)"]
    end

    subgraph Persistence["Persistence Layer"]
        CDR_CONS["CDR Consumer<br/>(Nhlanzeko)"]
        FOREX_CONS["Forex Consumer<br/>(Elsie)"]
    end

    subgraph Storage["PostgreSQL"]
        WTC_PROD[("wtc_prod<br/>crm_system.*")]
        WTC_ANALYTICS[("wtc_analytics<br/>cdr_data.* | forex_data.*")]
    end

    subgraph Transform["Transformation Layer — dbt (Brian)"]
        STAGING["Staging Views<br/>stg_crm_accounts<br/>stg_crm_addresses<br/>stg_crm_devices<br/>stg_forex_ticks"]
        MARTS["Analytics Marts<br/>customer_360<br/>customer_running_balances<br/>forex_summary<br/>cdr_summary_15min/30min/1hr"]
    end

    subgraph API["API Layer"]
        FLASK["CDR Usage API<br/>(Elsie)<br/>GET /api/data_usage"]
        WEBAPP["Web App<br/>localhost:5000"]
    end

    %% Source → Streaming
    SFTP -->|CSV files| TBD1
    TBD1 -->|produce| T1 & T2
    CRM_GEN -->|INSERT/UPDATE| WTC_PROD
    WTC_PROD -->|WAL changes| DBZ
    DBZ -->|stream| T4
    FOREX_GEN -->|produce| T3

    %% Streaming → Persistence
    T1 & T2 --> CDR_CONS
    T3 --> FOREX_CONS
    CDR_CONS -->|batch insert| WTC_ANALYTICS
    FOREX_CONS -->|batch insert| WTC_ANALYTICS

    %% Storage → Transform
    WTC_PROD --> STAGING
    WTC_ANALYTICS --> STAGING
    STAGING --> MARTS

    %% Transform → API
    WTC_ANALYTICS --> FLASK
    FLASK --> WEBAPP

    %% Styling
    classDef source fill:#4a9eff,stroke:#2563eb,color:#fff
    classDef broker fill:#ff6b6b,stroke:#dc2626,color:#fff
    classDef ingest fill:#fbbf24,stroke:#d97706,color:#000
    classDef persist fill:#a78bfa,stroke:#7c3aed,color:#fff
    classDef storage fill:#34d399,stroke:#059669,color:#000
    classDef transform fill:#f97316,stroke:#ea580c,color:#fff
    classDef api fill:#06b6d4,stroke:#0891b2,color:#fff

    class SFTP,CRM_GEN,FOREX_GEN source
    class RP0,RP1,RP2,T1,T2,T3,T4 broker
    class TBD1,DBZ ingest
    class CDR_CONS,FOREX_CONS persist
    class WTC_PROD,WTC_ANALYTICS storage
    class STAGING,MARTS transform
    class FLASK,WEBAPP api
```

---

## 2. Docker Container Architecture

```mermaid
graph LR
    subgraph Docker["docker compose up -d"]
        subgraph Infra["Infrastructure"]
            PG["postgres<br/>:15432"]
            SFTP["sftp<br/>:10022"]
            RP0["redpanda-0<br/>:19092"]
            RP1["redpanda-1<br/>:29092"]
            RP2["redpanda-2<br/>:39092"]
            CONSOLE["redpanda-console<br/>:18084"]
            DBZ["debezium<br/>:8083"]
        end

        subgraph Generators["Data Generators"]
            FOREX["forex"]
            CDR["cdr"]
            CRM["crm"]
        end

        subgraph Consumers["Kafka Consumers"]
            FC["forex-consumer"]
            CP["cdr-persistence"]
        end

        subgraph Apps["Applications"]
            API["cdr-api<br/>:5000"]
        end
    end

    subgraph Host["Host Machine (Manual)"]
        DBT["dbt run / dbt test"]
    end

    PG --- DBZ
    RP0 --- FC
    RP0 --- CP
    PG --- API
    PG ---|port 15432| DBT
```

---

## 3. Data Flow Pipeline

```mermaid
flowchart LR
    A["Raw CSV on SFTP"] -->|paramiko| B["Redpanda Topics"]
    C["CRM Tables"] -->|Debezium WAL| B
    D["Forex Generator"] -->|confluent-kafka| B

    B -->|Consumer| E["wtc_analytics DB"]
    C -->|Direct read| F["dbt Staging"]
    E -->|Source| F

    F -->|Transform| G["dbt Marts"]
    G -->|Query| H["REST API + Web App"]

    style A fill:#4a9eff,color:#fff
    style B fill:#ff6b6b,color:#fff
    style C fill:#4a9eff,color:#fff
    style D fill:#4a9eff,color:#fff
    style E fill:#34d399,color:#000
    style F fill:#fbbf24,color:#000
    style G fill:#f97316,color:#fff
    style H fill:#06b6d4,color:#fff
```

---

## 4. dbt Model Dependency Graph (DAG)

```mermaid
graph LR
    subgraph Sources["Sources (Raw Tables)"]
        S1["crm_system.accounts"]
        S2["crm_system.addresses"]
        S3["crm_system.devices"]
        S4["forex_data.forex_ticks"]
        S5["cdr_analytics.cdr_voice"]
        S6["cdr_analytics.cdr_data"]
        S7["mock_cdr_usage (seed)"]
    end

    subgraph Staging["Staging Layer (Views)"]
        ST1["stg_crm_accounts"]
        ST2["stg_crm_addresses"]
        ST3["stg_crm_devices"]
        ST4["stg_forex_ticks"]
        ST5["stg_mock_cdr_usage"]
    end

    subgraph Marts["Analytics Marts (Tables)"]
        M1["customer_360"]
        M2["forex_summary"]
        M3["customer_running_balances"]
        M4["cdr_summary_15min"]
        M5["cdr_summary_30min"]
        M6["cdr_summary_1hour"]
    end

    S1 --> ST1
    S2 --> ST2
    S3 --> ST3
    S4 --> ST4
    S7 --> ST5

    ST1 --> M1
    ST2 --> M1
    ST3 --> M1
    ST4 --> M2

    M1 --> M3
    ST5 --> M3
    M2 --> M3

    S5 --> M4 & M5 & M6
    S6 --> M4 & M5 & M6

    style S1 fill:#34d399,color:#000
    style S2 fill:#34d399,color:#000
    style S3 fill:#34d399,color:#000
    style S4 fill:#34d399,color:#000
    style S5 fill:#34d399,color:#000
    style S6 fill:#34d399,color:#000
    style S7 fill:#34d399,color:#000
    style ST1 fill:#fbbf24,color:#000
    style ST2 fill:#fbbf24,color:#000
    style ST3 fill:#fbbf24,color:#000
    style ST4 fill:#fbbf24,color:#000
    style ST5 fill:#fbbf24,color:#000
    style M1 fill:#f97316,color:#fff
    style M2 fill:#f97316,color:#fff
    style M3 fill:#f97316,color:#fff
    style M4 fill:#f97316,color:#fff
    style M5 fill:#f97316,color:#fff
    style M6 fill:#f97316,color:#fff
```
