import json
import re
from decimal import ROUND_HALF_UP, Decimal
from pathlib import Path

import pandas as pd

from .config import RATES, folder
from .generator import FIELDS

MAX = Decimal("9999999999.99")


def validate(row, rates):
    for key in ("txn_id", "customer_id", "merchant_id", "category"):
        if not row[key]:
            return "MISSING_" + key.upper(), None
    if pd.isna(row["occurred_at"]):
        return "INVALID_TIMESTAMP", None
    if row["currency"] not in RATES:
        return "UNSUPPORTED_CURRENCY", None
    if not re.fullmatch(r"-?[0-9]+(?:\.[0-9]{1,2})?", row["amount"]):
        return "INVALID_AMOUNT", None
    amount = Decimal(row["amount"])
    if amount <= 0:
        return "NON_POSITIVE_AMOUNT", None
    if amount > MAX:
        return "AMOUNT_OVERFLOW", None
    usd = (amount / Decimal(rates[row["currency"]])).quantize(
        Decimal(".01"), rounding=ROUND_HALF_UP
    )
    return ("AMOUNT_OVERFLOW", None) if usd > MAX else ("", usd)


def split(raw, rates):
    df = raw[FIELDS].fillna("").astype(str).apply(lambda col: col.str.strip())
    df["source_row"] = range(2, len(df) + 2)
    df["occurred_at"] = pd.to_datetime(df.timestamp, utc=True, errors="coerce", format="ISO8601")
    df = df.sort_values("occurred_at", kind="stable", na_position="first")
    duplicates = df.txn_id.ne("") & df.txn_id.duplicated(keep="last")
    df = df.loc[~duplicates].copy()
    results = [validate(row, rates) for row in df.to_dict("records")]
    df["rejection_reason"] = [x[0] for x in results]
    df["amount_usd"] = [x[1] for x in results]
    bad = df.rejection_reason.ne("")
    rejects = df.loc[bad, ["source_row", "rejection_reason"]].copy()
    rejects["payload"] = [
        json.dumps(row)
        for row in raw.loc[rejects.index, FIELDS].fillna("").astype(str).to_dict("records")
    ]
    valid = df.loc[
        ~bad,
        [
            "txn_id",
            "customer_id",
            "merchant_id",
            "category",
            "occurred_at",
            "currency",
            "amount",
            "amount_usd",
        ],
    ].copy()
    valid["transaction_date"] = valid.occurred_at.dt.date
    return valid, rejects, int(duplicates.sum())


def transform(day, csv_path, fx_path):
    raw = pd.read_csv(csv_path, dtype=str, keep_default_na=False)
    rates = json.loads(Path(fx_path).read_text(encoding="utf8"))["rates"]
    valid, rejects, duplicates = split(raw, rates)
    path = folder("processed", day)
    valid.to_csv(path / "valid.csv", index=False)
    rejects.to_csv(path / "quarantine.csv", index=False)
    return dict(
        batch_date=day,
        path=str(path),
        raw_total_count=len(raw),
        duplicate_count=duplicates,
        valid_count=len(valid),
        quarantined_count=len(rejects),
        raw_valid_amount_usd=str(sum(valid.amount_usd, Decimal("0.00"))),
    )
