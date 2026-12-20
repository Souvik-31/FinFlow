from datetime import date

from fastapi import FastAPI, HTTPException, Query

from .db import query
from .schemas import Audit, Category, Health, Reject

app = FastAPI(title="FinFlow")


@app.get("/health")
def health() -> Health:
    query("SELECT 1")
    return Health(status="ok")


@app.get("/reconciliation/{batch_date}")
def audit(batch_date: date) -> Audit:
    rows = query(
        """SELECT * FROM finflow_dw.reconciliation_audit
     WHERE batch_date=%s ORDER BY run_id DESC LIMIT 1""",
        (batch_date,),
    )
    if not rows:
        raise HTTPException(404, "No audit for this batch")
    return Audit(**rows[0])


@app.get("/analytics/top-merchants")
def merchants(limit: int = Query(5, ge=1, le=100)) -> list[Category]:
    return [
        Category(**row)
        for row in query(
            """SELECT category,sum(amount_usd) spend_usd,
     count(*) transaction_count FROM finflow_dw.fact_transactions
     JOIN finflow_dw.dim_merchants USING(merchant_id)
     GROUP BY category ORDER BY spend_usd DESC,category LIMIT %s""",
            (limit,),
        )
    ]


@app.get("/analytics/quarantine-summary")
def rejects(batch_date: date) -> list[Reject]:
    return [
        Reject(**row)
        for row in query(
            """SELECT rejection_reason,count(*) AS count
     FROM finflow_dw.quarantine_transactions WHERE batch_date=%s
     GROUP BY rejection_reason ORDER BY count DESC,rejection_reason""",
            (batch_date,),
        )
    ]
