# FinFlow delivery plan

Build a daily synthetic card warehouse with reproducible inputs, explicit rejects, independently checked batch totals and a read API. Assume UTC, stable merchant attributes, one writer and a local private network. Latest quotes are illustrative even for historical dates. Settlement, real card numbers, refunds, production authentication and cloud deployment are outside scope.

## Stack
Python 3.11 and Pandas support offline transformations. Decimal keeps cents exact. SQL on PostgreSQL 15 enforces keys and computes controls close to storage. Airflow TaskFlow on Astro schedules Docker containers. FastAPI and Pydantic define typed contracts. Ruff, pytest and GitHub Actions check changes on Linux.

## Milestones
- [x] 1 Design contracts, risks and diagrams
- [x] 2 Scaffold project, tables and analytical queries
- [x] 3 Generate, extract, validate, load and reconcile
- [x] 4 Wire daily Airflow graph
- [x] 5 Expose typed endpoints
- [x] 6 Add offline tests, database tests and CI
- [x] 7A Run standalone Compose locally and verify scheduled and manual Airflow batches in Codespaces
- [x] 7B Publish the [operating instructions](README.md) and API examples
- [x] 7C Review configuration, dependencies, diagrams and acceptance results

## Acceptance results

The [CI run on the pipeline implementation](https://github.com/Souvik-31/FinFlow/actions/runs/50643303440) passed Ruff, 18 unit tests including the Airflow DAG import, and 4 PostgreSQL integration tests. The [workflow history](https://github.com/Souvik-31/FinFlow/actions/workflows/ci.yml) tracks subsequent commits.

| Runtime check | Observed result |
| --- | --- |
| Local Compose, live FX and forced fallback | Both batches passed. The snapshots identified Frankfurter and the fallback respectively. |
| Local Astro Runtime | All five tasks succeeded in a DAG test against PostgreSQL. |
| Codespaces, Astro CLI 1.48.1 | The scheduled and manual runs each recorded a passing audit. All five manual task states were successful. |
| FastAPI | All four HTTP routes returned 200. Swagger UI also confirmed database connectivity. |
| Rerun and failure handling | Integration tests confirmed stable row counts, rollback on a failed load, and retained audit records on discrepancies. |

Each of the five full-size batches balanced 10,000 inputs against 9,500 facts, 416 quarantined rows and 84 duplicates, with a USD discrepancy of 0.00. The live totals depend on the latest quotes. See the [reproduction steps](README.md#run-in-codespaces) and [control definitions](architecture.md#persistence-and-controls).

## Risk register
|Risk|Control|
|---|---|
|Oversized XCom|Share mounted files and return paths and scalar controls|
|FX outage or partial payload|Bound retries, validate full response, log fallback and preserve provenance|
|Rounding drift|Divide by units per USD, half-up once per row, sum cents|
|Retry duplicates or interrupted load|Atomic date replacement and dimension upserts|
|Silent loss or double counting|Check both loaded counts, balance raw rows and compare dollars|
|Concurrent stage overwrite|One active DAG run, separate dates, avoid concurrent manual runs|
|Audit lost on failure|Commit audit before raising|
