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
- [ ] 7 Publish operating instructions
- [ ] Verify Ruff
- [ ] Verify unit tests including real DAG import
- [ ] Verify PostgreSQL integration and API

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
