CREATE SCHEMA IF NOT EXISTS finflow_dw;
SET LOCAL search_path TO finflow_dw;
CREATE TABLE IF NOT EXISTS dim_date(
 day date PRIMARY KEY, month int NOT NULL, year int NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_merchants(
 merchant_id text PRIMARY KEY, category text NOT NULL
);
CREATE TABLE IF NOT EXISTS dim_customers(
 customer_id text PRIMARY KEY, first_seen date NOT NULL
);
CREATE TABLE IF NOT EXISTS fact_transactions(
 batch_date date NOT NULL, txn_id text NOT NULL,
 occurred_at timestamptz NOT NULL,
 transaction_date date NOT NULL REFERENCES dim_date,
 merchant_id text NOT NULL REFERENCES dim_merchants,
 customer_id text NOT NULL REFERENCES dim_customers,
 currency text NOT NULL CHECK(currency IN ('USD','INR','EUR','GBP','JPY')),
 amount numeric(12,2) NOT NULL CHECK(amount>0),
 amount_usd numeric(12,2) NOT NULL CHECK(amount_usd>=0),
 PRIMARY KEY(batch_date,txn_id)
);
CREATE INDEX IF NOT EXISTS fact_day_merchant ON fact_transactions(transaction_date,merchant_id);
CREATE INDEX IF NOT EXISTS fact_customer_day ON fact_transactions(customer_id,transaction_date);
CREATE TABLE IF NOT EXISTS quarantine_transactions(
 batch_date date REFERENCES dim_date, source_row int,
 payload jsonb NOT NULL, rejection_reason text NOT NULL,
 PRIMARY KEY(batch_date,source_row)
);
CREATE TABLE IF NOT EXISTS reconciliation_audit(
 run_id bigint GENERATED ALWAYS AS IDENTITY PRIMARY KEY,
 batch_date date NOT NULL REFERENCES dim_date, checked_at timestamptz NOT NULL DEFAULT now(),
 status text NOT NULL CHECK(status IN ('PASSED','FAILED')),
 raw_total_count int NOT NULL, duplicate_count int NOT NULL,
 valid_count int NOT NULL, quarantined_count int NOT NULL,
 loaded_count int NOT NULL, loaded_quarantined int NOT NULL,
 raw_valid_amount_usd numeric(12,2) NOT NULL,
 loaded_fact_amount_usd numeric(12,2) NOT NULL, discrepancy numeric(12,2) NOT NULL
);
CREATE INDEX IF NOT EXISTS audit_latest ON reconciliation_audit(batch_date,run_id DESC);
