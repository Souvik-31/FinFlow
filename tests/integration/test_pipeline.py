import os
from decimal import Decimal

import pytest
from fastapi.testclient import TestClient

from api.main import app
from include.finflow.config import connect, sql
from include.finflow.extract import fetch
from include.finflow.generator import generate
from include.finflow.load import load
from include.finflow.reconcile import ReconciliationError, reconcile
from include.finflow.transform import transform

DAY = "2025-01-01"


@pytest.fixture
def batch(monkeypatch, tmp_path):
    monkeypatch.setenv("DATABASE_URL", os.environ["TEST_DATABASE_URL"])
    monkeypatch.setenv("FINFLOW_DATA", str(tmp_path))
    monkeypatch.setenv("FINFLOW_OFFLINE", "1")
    with connect() as conn:
        assert conn.info.dbname.endswith("_test"), "Use a disposable database ending in _test"
        conn.execute("DROP SCHEMA IF EXISTS finflow_dw CASCADE")
    return run()


def run():
    summary = transform(DAY, generate(DAY, 1200), fetch(DAY))
    assert reconcile(load(summary))["status"] == "PASSED"
    return summary


def test_rerun(batch):
    assert run() == batch
    with connect() as conn:
        assert (
            conn.execute("""SELECT loaded_count,loaded_quarantined,duplicate_count,
        raw_total_count,status FROM finflow_dw.reconciliation_audit""").fetchall()
            == [(1140, 50, 10, 1200, "PASSED")] * 2
        )
        conn.execute(sql("analytics"))


def test_api(batch):
    client = TestClient(app)

    def get(url):
        result = client.get(url)
        assert result.status_code == 200
        return result.json()

    assert get("/health") == {"status": "ok"}
    audit = get("/reconciliation/" + DAY)
    assert audit["status"] == "PASSED" and audit["loaded_count"] == 1140
    assert audit["loaded_fact_amount_usd"] == batch["raw_valid_amount_usd"]
    top = get("/analytics/top-merchants?limit=6")
    assert len(top) == 6 and sum(Decimal(row["spend_usd"]) for row in top) == Decimal(
        batch["raw_valid_amount_usd"]
    )
    assert get("/analytics/top-merchants") == top[:5]
    rejects = get("/analytics/quarantine-summary?batch_date=" + DAY)
    assert {r["rejection_reason"]: r["count"] for r in rejects} == dict(
        NON_POSITIVE_AMOUNT=20,
        MISSING_MERCHANT_ID=10,
        INVALID_TIMESTAMP=10,
        UNSUPPORTED_CURRENCY=10,
    )


def test_discrepancies(batch):
    total = Decimal(batch["raw_valid_amount_usd"])
    reconcile({**batch, "raw_valid_amount_usd": total + Decimal(".01")})
    for change in [
        dict(raw_valid_amount_usd=total + Decimal(".02")),
        dict(raw_total_count=1199),
        dict(valid_count=1139, quarantined_count=51),
    ]:
        with pytest.raises(ReconciliationError):
            reconcile({**batch, **change})
    with connect() as conn:
        assert conn.execute(
            "SELECT count(*) FROM finflow_dw.reconciliation_audit WHERE status='FAILED'"
        ).fetchone() == (3,)


def test_rollback(batch):
    from pathlib import Path

    from psycopg.errors import UniqueViolation

    path = Path(batch["path"]) / "valid.csv"
    with path.open("ab") as stream:
        stream.write(path.read_bytes().splitlines(keepends=True)[1])
    with pytest.raises(UniqueViolation):
        load(batch)
    assert reconcile(batch)["status"] == "PASSED"
