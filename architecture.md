# FinFlow architecture

    CSV generator + Frankfurter -> raw files -> Airflow dependencies
        -> Pandas validation -> processed CSV -> PostgreSQL star + audit -> FastAPI

```mermaid
flowchart LR
    A[Ingestion] --> B[Date staging]
    B --> C[Airflow TaskFlow]
    C --> D[Pandas quality gate]
    D --> E[PostgreSQL star and rejects]
    E --> F[SQL reconciliation]
    F --> G[Audit]
    E --> H[FastAPI]
    G --> H
```

Airflow also launches both producers in parallel. Only paths and controls cross task boundaries. Staging is shared by local workers.

```mermaid
erDiagram
    dim_date ||--o{ fact_transactions : occurred
    dim_customers ||--o{ fact_transactions : buys
    dim_merchants ||--o{ fact_transactions : sells
    dim_date ||--o{ quarantine_transactions : received
    dim_date ||--o{ reconciliation_audit : checked
    dim_date {
        date day PK
        int month
        int year
    }
    dim_customers {
        text customer_id PK
        date first_seen
    }
    dim_merchants {
        text merchant_id PK
        text category
    }
    fact_transactions {
        date batch_date PK
        text txn_id PK
        timestamptz occurred_at
        date transaction_date FK
        text customer_id FK
        text merchant_id FK
        text currency
        numeric amount
        numeric amount_usd
    }
    quarantine_transactions {
        date batch_date PK,FK
        int source_row PK
        jsonb payload
        text rejection_reason
    }
    reconciliation_audit {
        bigint run_id PK
        date batch_date FK
        timestamptz checked_at
        text status
        int raw_total_count
        int duplicate_count
        int valid_count
        int quarantined_count
        int loaded_count
        int loaded_quarantined
        numeric raw_valid_amount_usd
        numeric loaded_fact_amount_usd
        numeric discrepancy
    }
```

## Quality contract
Trim strings. For each nonempty transaction ID retain the newest parseable UTC timestamp, breaking ties by last input row. Invalid times rank last. Count discarded rows separately. First matching rule wins on retained rows.

|Condition|rejection_reason|
|---|---|
|Empty transaction ID|MISSING_TXN_ID|
|Empty customer|MISSING_CUSTOMER_ID|
|Empty merchant|MISSING_MERCHANT_ID|
|Empty category|MISSING_CATEGORY|
|Unparseable ISO timestamp|INVALID_TIMESTAMP|
|Outside USD, INR, GBP, EUR, JPY|UNSUPPORTED_CURRENCY|
|Malformed amount or more than two fractional digits|INVALID_AMOUNT|
|Zero or negative|NON_POSITIVE_AMOUNT|
|Original or normalized amount exceeds numeric capacity|AMOUNT_OVERFLOW|

Quotes express foreign units per USD. Divide before rounding half up to cents. A positive micro-payment may convert to zero. Input must have all headers. Corrupt files fail the task.

## Persistence and controls
Use logical date partitions with composite primary keys beginning with batch_date. Customer/date and date/merchant indexes support histories and ranges. Move to monthly range partitions when retention requires cheap drops. Upsert dimensions and replace both date slices in one transaction. Keep every audit attempt. SQL requires raw_total_count = valid_count + quarantined_count + duplicate_count, both staged counts equal their loaded counterparts and abs(loaded_fact_amount_usd - raw_valid_amount_usd) <= 0.01. Expected dollars come from validated rows before serialization. Empty sums are zero. Controls detect aggregate differences, not offsetting row errors.

## Cloud mapping
Replace local date paths with identical object keys in Cloud Storage, using object downloads/uploads at the file boundary. Keep the DataFrame contract. Replace the loader callable with BigQuery staging load jobs, MERGE dimensions and transactional partition DELETE/INSERT. Map schema to dataset, numeric to NUMERIC with cent rounding, jsonb to JSON, timestamptz to TIMESTAMP. Partition on batch_date and cluster on customer and merchant. Port audit SQL and API queries to named parameters and enforce key uniqueness in checks because BigQuery constraints are informational.
