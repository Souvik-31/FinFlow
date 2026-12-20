import os
from datetime import date
from pathlib import Path

import psycopg

ROOT = Path(__file__).resolve().parents[1]
RATES = {"USD": "1", "EUR": "0.92", "INR": "83", "GBP": "0.79", "JPY": "150"}


def folder(stage, day):
    path = (
        Path(os.getenv("FINFLOW_DATA", ROOT / "data")) / stage / date.fromisoformat(day).isoformat()
    )
    path.mkdir(parents=True, exist_ok=True)
    return path


def sql(name):
    return (ROOT / "sql" / (name + ".sql")).read_text(encoding="utf8")


def connect():
    return psycopg.connect(os.environ["DATABASE_URL"], connect_timeout=5)
