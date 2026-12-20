from datetime import date, datetime
from decimal import Decimal
from typing import Literal

from pydantic import BaseModel


class Health(BaseModel):
    status: Literal["ok"]


class Audit(BaseModel):
    run_id: int
    batch_date: date
    checked_at: datetime
    status: Literal["PASSED", "FAILED"]
    raw_total_count: int
    valid_count: int
    duplicate_count: int
    quarantined_count: int
    loaded_count: int
    loaded_quarantined: int
    raw_valid_amount_usd: Decimal
    loaded_fact_amount_usd: Decimal
    discrepancy: Decimal


class Category(BaseModel):
    category: str
    spend_usd: Decimal
    transaction_count: int


class Reject(BaseModel):
    rejection_reason: str
    count: int
