from .config import connect, sql


class ReconciliationError(RuntimeError):
    pass


def reconcile(summary):
    with connect() as conn:
        status, run_id, delta = conn.execute(sql("reconcile"), summary).fetchone()
    if status != "PASSED":
        raise ReconciliationError(
            f"Audit {run_id} failed for {summary['batch_date']}, USD delta {delta}"
        )
    return {"status": status, "run_id": run_id, "discrepancy": str(delta)}
