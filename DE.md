# Data Movement: On-Prem → Bronze → Silver → Gold (AWS)

```mermaid
flowchart LR
    subgraph SRC["On-Prem Sources"]
        direction TB
        DB1[("Oracle / SQL Server")]
        DB2[("MySQL / PostgreSQL")]
        FS["Flat Files / SFTP"]
    end

    subgraph ING["Ingestion"]
        direction TB
        DMS["AWS DMS<br/>Full Load + CDC"]
        GLI["AWS Glue<br/>JDBC / File Ingest Job"]
    end

    subgraph LAKE["S3 Data Lake - Medallion Architecture"]
        direction LR
        BRZ[("🥉 Bronze<br/>Raw, as-is<br/>Parquet / CSV")]
        SLV[("🥈 Silver<br/>Cleansed, Conformed<br/>Deduped, Typed")]
        GLD[("🥇 Gold<br/>Aggregated<br/>Business-ready")]
    end

    ATH["🔍 Amazon Athena<br/>Raw Data Exploration<br/>Profile & validate source data"]
    USR(["Analysts / Data Engineers"])

    CAT["Glue Data Catalog"]
    CON["Athena / Redshift / QuickSight"]

    DB1 -->|"Via VPN / Direct Connect"| DMS
    DB2 -->|"Via VPN / Direct Connect"| DMS
    DB1 -.->|"JDBC"| GLI
    FS -->|"Batch files"| GLI

    DMS -->|"Land raw data"| BRZ
    GLI -->|"Land raw data"| BRZ

    BRZ ==>|"SQL on raw data"| ATH
    ATH --> USR

    BRZ -->|"Glue ETL Job<br/>clean, dedupe, cast,<br/>standardize, apply CDC"| SLV
    SLV -->|"Glue ETL Job<br/>join, aggregate,<br/>build facts/dims"| GLD

    BRZ -.-> CAT
    SLV -.-> CAT
    GLD -.-> CAT
    CAT --> CON
    GLD --> CON

    classDef src fill:#e3e3e3,stroke:#555,color:#000
    classDef ing fill:#ffe0b2,stroke:#e65100,color:#000
    classDef bronze fill:#cd7f32,stroke:#7a4a1a,color:#fff
    classDef silver fill:#c0c0c0,stroke:#666,color:#000
    classDef gold fill:#ffd700,stroke:#b8860b,color:#000
    classDef svc fill:#bbdefb,stroke:#0d47a1,color:#000

    class DB1,DB2,FS src
    class DMS,GLI ing
    class BRZ bronze
    class SLV silver
    class GLD gold
    class CAT,CON svc
    classDef athena fill:#c8e6c9,stroke:#1b5e20,color:#000
    class ATH,USR athena
```

## Flow Summary

| Stage | Tool | What happens |
|---|---|---|
| Source → Bronze | **AWS DMS** | Database replication: full load followed by ongoing CDC; raw data lands in S3 Bronze |
| Source → Bronze | **AWS Glue** | JDBC pulls and flat-file ingestion; raw data lands in S3 Bronze |
| Bronze (explore) | **Amazon Athena** | Users query raw Bronze data with SQL to profile, validate and spot data issues before it is transformed to Silver/Gold |
| Bronze → Silver | **AWS Glue ETL** | Cleanse, deduplicate, cast data types, standardize values, apply CDC (merge/upsert) |
| Silver → Gold | **AWS Glue ETL** | Join, aggregate, build fact and dimension tables for business use |
| All layers | **Glue Data Catalog** | Registers tables so Athena, Redshift and QuickSight can query them |
