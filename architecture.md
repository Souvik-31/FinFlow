# FinFlow architecture

    Airflow daily DAG or standalone Python entry point
        CSV generator + FX client -> raw files -> pandas -> processed CSV
        -> PostgreSQL facts, dimensions and quarantine -> SQL checks -> audit
        FastAPI reads facts, merchant categories, quarantine and audit history

```mermaid
flowchart LR
    subgraph DAG["Airflow TaskFlow · financial_etl"]
        A[Generate CSV] -->|Raw path| D[Validate and convert]
        B[Fetch FX or use fallback] -->|FX path| D
        D -->|Processed path and controls| E[Load warehouse]
        E -->|Expected counts and USD| F[Reconcile]
    end
    E --> W[("PostgreSQL star and quarantine")]
    W -->|Actual counts and USD| F
    F --> G[("Audit history")]
    W --> H[FastAPI]
    G --> H
```

Airflow schedules the graph daily in UTC with catchup disabled, one active run and two retries with exponential backoff. The first two tasks run in parallel. The raw and processed files live under shared date folders in `include/data/`. XCom carries paths and control totals. The [standalone entry point](include/finflow/__main__.py) calls the same functions sequentially.

The Astro scheduler joins the Compose warehouse network `finflow-local_default`. Airflow keeps its own metadata database. FinFlow writes business data to the `finflow_dw` schema in the separate `warehouse` service. Run only one writer per batch date across both execution modes.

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

Quotes express foreign units per USD. Divide before rounding half up to cents. A positive micro-payment may convert to zero. Missing required CSV columns fail the task. The FX client requests the latest quotes even for historical batch dates. It records the source in `fx.json` and includes the quote date for live responses.

## Persistence and controls

The [schema](include/sql/schema.sql) uses ordinary tables with composite keys beginning with `batch_date` for facts and quarantine. The fact's `transaction_date` references the calendar dimension and can differ from the batch date. Indexes on `(customer_id, transaction_date)` and `(transaction_date, merchant_id)` support customer histories and merchant reporting. Monthly range partitions are a future option for retention.

The loader upserts dimensions and replaces both date slices in one transaction. A failed load rolls back. After commit, [reconciliation SQL](include/sql/reconcile.sql) compares the loaded rows with the pre-serialization controls. All four conditions must hold.

```text
raw_total_count = valid_count + quarantined_count + duplicate_count
loaded_count = valid_count
loaded_quarantined = quarantined_count
abs(loaded_fact_amount_usd - raw_valid_amount_usd) <= 0.01
```

Empty sums are zero. The signed discrepancy is loaded USD minus validated USD. The audit commits before a failed check raises an exception, so failed batches remain visible. The audit endpoint returns the latest attempt for a date. Analytics include all loaded facts regardless of audit status. These aggregate checks can miss offsetting row errors.

## Cloud mapping
Replace local date paths with identical object keys in Cloud Storage, using object downloads/uploads at the file boundary. Keep the DataFrame contract. Replace the loader callable with BigQuery staging load jobs, MERGE dimensions and transactional partition DELETE/INSERT. Map schema to dataset, numeric to NUMERIC with cent rounding, jsonb to JSON, timestamptz to TIMESTAMP. Partition on batch_date and cluster on customer and merchant. Port audit SQL and API queries to named parameters and enforce key uniqueness in checks because BigQuery constraints are informational.
