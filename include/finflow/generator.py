import csv
import random
from datetime import datetime, timedelta
from decimal import Decimal

from .config import RATES, folder

FIELDS = ["txn_id", "customer_id", "merchant_id", "category", "timestamp", "currency", "amount"]


def generate(day, n=10000, seed=42):
    rng = random.Random(f"{day}/{seed}")
    path = folder("raw", day) / "transactions.csv"
    anomalies = {i: j % 6 for j, i in enumerate(rng.sample(range(1, n, 2), n // 20))}
    with path.open("w", newline="", encoding="utf8") as stream:
        writer = csv.writer(stream)
        writer.writerow(FIELDS)
        for i in range(n):
            m = rng.randrange(100)
            currency = rng.choice(list(RATES))
            amount = (Decimal(rng.randint(100, 50000)) * Decimal(RATES[currency]) / 100).quantize(
                Decimal(".01")
            )
            stamp = datetime.fromisoformat(day) + timedelta(seconds=rng.randrange(86400))
            row = [
                f"{day}-{i}",
                f"C{rng.randrange(1000)}",
                f"M{m}",
                ("Dining", "Travel", "Retail", "Grocery", "Fuel", "Health")[m % 6],
                stamp.isoformat() + "Z",
                currency,
                amount,
            ]
            if i in anomalies:
                col, value = [
                    (0, f"{day}-{i - 1}"),
                    (6, -amount),
                    (6, 0),
                    (2, ""),
                    (5, "XYZ"),
                    (4, "bad-time"),
                ][anomalies[i]]
                row[col] = value
            writer.writerow(row)
    return str(path)
