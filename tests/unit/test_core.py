import json
from decimal import Decimal
from pathlib import Path
from unittest.mock import MagicMock

import pandas as pd
import pytest
import requests

from include.finflow import extract, reconcile
from include.finflow.config import RATES
from include.finflow.generator import generate
from include.finflow.transform import split, transform

DAY = "2025-01-01"
ROW = dict(
    txn_id="T",
    merchant_id="M",
    customer_id="C",
    category="Food",
    timestamp=DAY + "T01:00:00Z",
    currency="EUR",
    amount="2.01",
)


@pytest.mark.parametrize(
    "field,value,reason",
    [
        ("txn_id", "", "MISSING_TXN_ID"),
        ("customer_id", " ", "MISSING_CUSTOMER_ID"),
        ("merchant_id", None, "MISSING_MERCHANT_ID"),
        ("category", "", "MISSING_CATEGORY"),
        ("timestamp", "not-time", "INVALID_TIMESTAMP"),
        ("currency", "ABC", "UNSUPPORTED_CURRENCY"),
        ("amount", "NaN", "INVALID_AMOUNT"),
        ("amount", "1.001", "INVALID_AMOUNT"),
        ("amount", "0", "NON_POSITIVE_AMOUNT"),
        ("amount", "-9", "NON_POSITIVE_AMOUNT"),
        ("amount", "9999999999.99", "AMOUNT_OVERFLOW"),
        ("amount", "10000000000", "AMOUNT_OVERFLOW"),
    ],
)
def test_rules(field, value, reason):
    valid, bad, n = split(pd.DataFrame([{**ROW, field: value}]), RATES)
    assert valid.empty and n == 0 and bad.rejection_reason.tolist() == [reason]


def test_latest_and_rounding():
    raw = pd.DataFrame([ROW, {**ROW, "timestamp": "bad"}, {**ROW, "timestamp": DAY, "amount": "4"}])
    valid, bad, n = split(raw, {"EUR": "2"})
    assert n == 2 and bad.empty
    assert valid.amount_usd.tolist() == [Decimal("1.01")]


def test_extract_and_repeat(tmp_path, monkeypatch):
    monkeypatch.setenv("FINFLOW_DATA", str(tmp_path))
    monkeypatch.delenv("FINFLOW_OFFLINE", raising=False)
    get = MagicMock(side_effect=requests.Timeout)
    monkeypatch.setattr(extract.requests, "get", get)
    monkeypatch.setattr(extract.time, "sleep", lambda _: None)
    fx = extract.fetch(DAY)
    assert get.call_count == 3 and json.loads(Path(fx).read_text())["rates"] == RATES
    raw = generate(DAY, 120)
    before = Path(raw).read_bytes()
    assert Path(generate(DAY, 120)).read_bytes() == before
    summary = transform(DAY, raw, fx)
    assert summary["valid_count"] == 114 and summary["duplicate_count"] == 1
    json.dumps(summary)
    get.side_effect = None
    get.return_value.text = json.dumps(dict(base="USD", date=DAY, rates=RATES))
    assert json.loads(Path(extract.fetch(DAY)).read_text())["source"] == "frankfurter"


@pytest.mark.parametrize("status", ["FAILED", "PASSED"])
def test_audit_result(monkeypatch, status):
    connect = MagicMock()
    monkeypatch.setattr(reconcile, "connect", connect)
    manager = connect.return_value
    manager.__enter__.return_value.execute.return_value.fetchone.return_value = (status, 1, 0)
    if status == "FAILED":
        with pytest.raises(reconcile.ReconciliationError):
            reconcile.reconcile({"batch_date": DAY})
    else:
        assert reconcile.reconcile({})["status"] == status
    manager.__exit__.assert_called_once_with(None, None, None)


def test_empty_batch(tmp_path, monkeypatch):
    monkeypatch.setenv("FINFLOW_DATA", str(tmp_path))
    monkeypatch.setenv("FINFLOW_OFFLINE", "1")
    summary = transform(DAY, generate(DAY, 0), extract.fetch(DAY))
    assert summary["valid_count"] == summary["quarantined_count"] == 0
    assert summary["raw_valid_amount_usd"] == "0.00"
