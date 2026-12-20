# FinFlow

[![FinFlow CI](https://github.com/Souvik-31/FinFlow/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/Souvik-31/FinFlow/actions/workflows/ci.yml)

FinFlow loads daily batches of synthetic card transactions into PostgreSQL and checks row counts and dollar totals against the source. Analysts can query spending in USD, investigate rejected records, and check the latest reconciliation before using a batch in a report.

**Verified example** · The January 1, 2025 batch contained 10,000 rows. FinFlow loaded 9,500 transactions, quarantined 416 and counted 84 duplicates. The validated and loaded totals both came to **$2,298,818.01**, a **$0.00 discrepancy**.

[Run in Codespaces](#run-in-codespaces) · [Docker Compose only](#docker-compose-only) · [API examples](#api-examples) · [Tests](#tests) · [Architecture and ERD](architecture.md)

## How a batch moves through FinFlow

```mermaid
flowchart TD
    subgraph DAG["Airflow · financial_etl · daily UTC"]
        G["generate_transactions"] -->|transactions.csv| T["transform_and_validate"]
        F["fetch_fx_rates"] -->|fx.json| T
        T -->|valid.csv and quarantine.csv| L["load_warehouse"]
        L -->|Batch counts and USD total| R["reconcile_batch"]
    end
    FX["Frankfurter or offline rates"] --> F
    L -->|Atomic batch replacement| W[("PostgreSQL · facts, dimensions and quarantine")]
    W -->|Actual counts and USD total| R
    R --> A[("reconciliation_audit")]
    W --> API["FastAPI · spend and rejection summaries"]
    A --> API
```

The two producers run in parallel. Airflow passes paths and small summaries through XCom. Workers share raw and processed files under `include/data/{raw,processed}/YYYY-MM-DD/`.

For each nonempty transaction ID, FinFlow keeps the row with the latest parseable timestamp. It checks the retained rows against the [quality rules](architecture.md#quality-contract) and preserves each rejected payload with its first rejection reason. For USD, EUR, GBP, INR and JPY, it divides the original amount by the quoted currency units per USD and rounds once to cents.

| Component | Role |
| --- | --- |
| Python 3.11 and pandas | Generate seeded batches with 5% anomalies, deduplicate and validate rows |
| Python Decimal and PostgreSQL 15 | Round each conversion half up to cents and store money as `NUMERIC(12,2)` |
| Airflow TaskFlow and Astro CLI | Schedule the five tasks, retry failures and limit the DAG to one active run |
| Docker Compose | Run the warehouse, standalone pipeline and API |
| FastAPI and Pydantic | Serve typed, read-only responses |
| pytest, Ruff and GitHub Actions | Check transformations, DAG dependencies, database behavior and API responses |

### What a passing audit means

- Every input row falls into exactly one group. `raw_total_count = valid_count + quarantined_count + duplicate_count`.
- The loaded fact and quarantine counts each match their staged counts.
- The absolute difference between the validated USD total and the SQL sum of loaded facts is at most **$0.01**.

The loader upserts dimensions and replaces the date's facts and rejects in one transaction. A rerun appends another audit record. If a check fails, FinFlow commits the `FAILED` audit before raising `ReconciliationError`. The load has already committed, so check the latest audit before reporting. Aggregate checks cannot detect offsetting row errors.

## Run in Codespaces

Open a [Codespace on FinFlow](https://github.com/codespaces/new/Souvik-31/FinFlow) with the `main` branch. A two-core machine was sufficient for the verified run. Use Bash at the repository root. No external warehouse or FX key is required. Keep forwarded ports private and stop the Codespace when finished to conserve included usage.

### 1. Configure the warehouse

These steps also work in a local Linux checkout with Docker Compose v2+, Bash, curl and OpenSSL. For a local checkout, clone [the repository](https://github.com/Souvik-31/FinFlow) and enter its root first. Compose binds both the warehouse and the unauthenticated API to the host's loopback interface.

```bash
docker version
docker compose version
if [ ! -e .env ]; then
  (umask 077 && sed "s/REPLACE_ME/$(openssl rand -hex 18)/g" .env.example > .env)
fi
docker compose up -d --wait warehouse
docker compose ps
```

Expect a healthy `warehouse`. The first startup creates the `finflow-local_default` network used by the Astro scheduler. If you already have a `.env`, check that both password entries match the initialized database. Keep this file out of Git.

| Setting | Meaning |
| --- | --- |
| `POSTGRES_PASSWORD` | Password used when PostgreSQL initializes its data volume |
| `DATABASE_URL` | Astro's connection to `warehouse:5432/finflow`. Host clients use `127.0.0.1:55432` |
| `FINFLOW_OFFLINE` | `0` tries live FX up to three times, then falls back. `1` skips the network |
| `BATCH_DATE` | Standalone Compose batch date, default `2025-01-01`. Airflow uses its UTC logical date |

**For a standalone run**, skip to [Docker Compose only](#docker-compose-only) after this step.

### 2. Start Astro and trigger the DAG

The verified Codespace used Astro CLI 1.48.1. The following uses the [Astronomer installer](https://www.astronomer.io/docs/astro/cli/install-cli).

```bash
command -v astro || (curl -fsSL https://install.astronomer.io | sudo bash -s)
astro version
astro dev start --no-browser --wait 6m
astro dev ps
```

Open forwarded port **8080** for the Airflow UI. The following commands target the scheduler in this fresh Codespace. Unpausing may also start the latest scheduled interval. The manual run waits its turn.

```bash
scheduler=$(docker network inspect finflow-local_default \
  --format '{{range .Containers}}{{println .Name}}{{end}}' | grep scheduler)
af() { docker exec "$scheduler" airflow "$@"; }
af dags unpause financial_etl
af dags trigger -e 2025-01-04T00:00:00Z -r manual__finflow7a financial_etl
af tasks states-for-dag-run financial_etl manual__finflow7a
```

Repeat the last command until all five tasks show `success`. The example uses a fixed logical date and run ID. If that run already exists, inspect it or clear its tasks from Airflow's Grid view to reprocess the date. For a new run, choose an unused date and ID.

### 3. Inspect the warehouse

```bash
docker compose exec -T warehouse psql -U finflow -d finflow <<'SQL'
SELECT run_id, batch_date, status, raw_total_count, loaded_count,
       loaded_quarantined, duplicate_count, raw_valid_amount_usd,
       loaded_fact_amount_usd, discrepancy
FROM finflow_dw.reconciliation_audit
ORDER BY run_id DESC LIMIT 5;

SELECT batch_date, count(*) AS facts, sum(amount_usd) AS loaded_usd
FROM finflow_dw.fact_transactions
GROUP BY batch_date ORDER BY batch_date DESC LIMIT 5;
SQL
```

The verified manual run loaded 9,500 facts totaling **$2,316,663.24**. Live runs use the latest available quotes even for historical dates, so dollar totals can change. Check the source in `include/data/raw/2025-01-04/fx.json`. Use offline mode for repeatable quotes.

### 4. Serve the Airflow results

Start the API without starting a second pipeline. In Codespaces, open port **8000** from the Ports panel and append `/docs` for Swagger UI.

```bash
docker compose up -d --build --no-deps api
curl --retry 10 --retry-connrefused --retry-delay 1 -fsS http://127.0.0.1:8000/health
```

Use `2025-01-04` for the date-specific [API examples](#api-examples) after this run. To run the four analytical queries directly, use the following command.

```bash
docker compose exec -T warehouse psql -U finflow -d finflow -v ON_ERROR_STOP=1 < include/sql/analytics.sql
```

## Docker Compose only

Complete [step 1](#1-configure-the-warehouse) first. This path runs the same Python pipeline without an Airflow scheduler. Run one writer at a time. If Astro is already running, let active runs finish and stop Astro first.

```bash
BATCH_DATE=2025-01-01 docker compose up -d --build
docker compose ps -a
docker compose logs pipeline
cat include/data/raw/2025-01-01/fx.json
```

The pipeline is a one-time job. Expect `Exited (0)`, a `PASSED` audit and a running API. To exercise the offline path on a different date while the warehouse is running, use the following commands.

```bash
docker compose run --rm --no-deps -e FINFLOW_OFFLINE=1 pipeline python -m include.finflow 2025-01-02
cat include/data/raw/2025-01-02/fx.json
```

The second snapshot should show `"source": "fallback"`. Repeat the [warehouse queries](#3-inspect-the-warehouse) to compare batches. Rerunning the same date should leave the fact count unchanged and add an audit attempt.

## API examples

Open [Swagger UI](http://127.0.0.1:8000/docs) locally or use the forwarded URL in Codespaces. Expand **GET /health**, select **Try it out**, then **Execute**. A 200 response confirms that the API can query PostgreSQL.

Run the commands below in the same Bash session. Examples come from the two standalone batches above. Run IDs, timestamps and live FX totals vary. Set `day=2025-01-04` instead for the manual Airflow run.

```bash
base=http://127.0.0.1:8000
day=2025-01-01
curl -fsS "$base/health"
```

```json
{"status":"ok"}
```

**Latest audit for a batch** · Returns HTTP 404 when no audit exists. Monetary values are decimal strings.

```bash
curl -fsS "$base/reconciliation/$day"
```

```json
{
  "run_id": 1,
  "batch_date": "2025-01-01",
  "checked_at": "2026-12-20T15:40:15.223322Z",
  "status": "PASSED",
  "raw_total_count": 10000,
  "valid_count": 9500,
  "duplicate_count": 84,
  "quarantined_count": 416,
  "loaded_count": 9500,
  "loaded_quarantined": 416,
  "raw_valid_amount_usd": "2298818.01",
  "loaded_fact_amount_usd": "2298818.01",
  "discrepancy": "0.00"
}
```

**Top merchant categories** · Aggregates all loaded dates. The default limit is 5 and the allowed range is 1–100.

```bash
curl -fsS "$base/analytics/top-merchants?limit=1"
```

```json
[{"category":"Dining","spend_usd":"814162.32","transaction_count":3302}]
```

**Quarantined rows by reason** · Discarded duplicates are counted separately in the audit.

```bash
curl -fsS "$base/analytics/quarantine-summary?batch_date=$day"
```

```json
[
  {"rejection_reason":"NON_POSITIVE_AMOUNT","count":167},
  {"rejection_reason":"INVALID_TIMESTAMP","count":83},
  {"rejection_reason":"MISSING_MERCHANT_ID","count":83},
  {"rejection_reason":"UNSUPPORTED_CURRENCY","count":83}
]
```

## Tests

Use Python 3.11 on Linux or in Codespaces. The [CI workflow](.github/workflows/ci.yml) runs lint and unit tests alongside a separate PostgreSQL 15 integration job on pushes and pull requests to `main`.

```bash
python3.11 -m venv .venv
source .venv/bin/activate
python -m pip install -r requirements-dev.txt apache-airflow==2.11.0
ruff check .
pytest -q tests/unit
```

**Use a disposable database.** The integration fixture drops and recreates the `finflow_dw` schema in a database ending in `_test`. The following subshell creates a separate PostgreSQL container, assigns a free loopback port and removes that container on exit.

```bash
(
  set -eu
  password=$(openssl rand -hex 18)
  db=$(docker run -d --rm -p 127.0.0.1::5432 -e POSTGRES_USER=finflow \
    -e POSTGRES_DB=finflow_test -e POSTGRES_PASSWORD="$password" postgres:15)
  trap 'docker stop "$db" >/dev/null' EXIT
  port=$(docker port "$db" 5432/tcp | cut -d: -f2)
  for attempt in {1..30}; do
    if docker exec "$db" pg_isready -h 127.0.0.1 -U finflow -d finflow_test; then
      break
    fi
    sleep 2
  done
  export TEST_DATABASE_URL="postgresql://finflow:$password@127.0.0.1:$port/finflow_test"
  pytest -q tests/integration
)
```

The verified suite covers 18 unit tests and 4 integration tests, including DAG dependencies, reruns, failed audits, rollback and all four API routes.

## Shutdown and troubleshooting

- **Astro** · In the same shell, run `af dags pause financial_etl` after the last run completes, then `astro dev stop`.
- **Compose** · Run `docker compose down` after stopping Astro. This preserves the named warehouse volume. Stop the Codespace separately from the [Codespaces dashboard](https://github.com/codespaces).
- **Missing network** · Start the Compose warehouse before Astro. Keep the default Compose project name so the scheduler can join `finflow-local_default`.
- **Multiple override files** · Standalone Compose selects `compose.override.yaml`. Astro uses `docker-compose.override.yml` to connect the scheduler to the warehouse.
- **API unavailable** · Inspect `docker compose ps -a` and `docker compose logs pipeline api`. In standalone mode the API waits for a successful pipeline exit.

## Repository guide

| Path | What to look for |
| --- | --- |
| [plan.md](plan.md) | Scope, milestones and risks |
| [architecture.md](architecture.md) | Entity relationships, rejection codes, controls and cloud adapter design |
| [dags/financial_etl_dag.py](dags/financial_etl_dag.py) | Daily Airflow graph, retry policy and task dependencies |
| [include/finflow/](include/finflow/) | Generator, FX client, transformations, loader, reconciliation and standalone entry point |
| [include/sql/schema.sql](include/sql/schema.sql) | Star schema, quarantine, audit tables and indexes |
| [include/sql/reconcile.sql](include/sql/reconcile.sql) | SQL controls and audit insert |
| [include/sql/analytics.sql](include/sql/analytics.sql) | Seven-day spend, category shares, outliers and rejection trends |
| [api/](api/) | HTTP routes, database queries and response models |
| [tests/unit/](tests/unit/) and [tests/integration/](tests/integration/) | Offline tests and database-backed checks |
| [compose.yaml](compose.yaml) and [Dockerfile](Dockerfile) | Standalone services and Astro Runtime image |

FinFlow uses synthetic data and assumes a private development environment. The API has no authentication. Keep real payment data out of this demo.
