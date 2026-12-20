import json
import logging
import os
import time
from decimal import Decimal, InvalidOperation

import requests

from .config import RATES, folder


def fetch(day):
    snapshot = {"source": "fallback", "rates": RATES}
    for attempt in range(0 if os.getenv("FINFLOW_OFFLINE") == "1" else 3):
        try:
            response = requests.get("https://api.frankfurter.app/latest?from=USD", timeout=(3, 8))
            response.raise_for_status()
            data = json.loads(response.text, parse_float=Decimal)
            if data["base"] != "USD":
                raise ValueError("wrong quote base")
            rates = {"USD": "1"}
            for key in RATES.keys() - {"USD"}:
                value = Decimal(data["rates"][key])
                if not value.is_finite() or not Decimal("0.000001") <= value <= 1000000:
                    raise ValueError("invalid rate")
                rates[key] = str(value)
            snapshot = {"source": "frankfurter", "date": data["date"], "rates": rates}
            break
        except (
            requests.RequestException,
            ValueError,
            KeyError,
            TypeError,
            InvalidOperation,
        ) as exc:
            logging.warning("FX attempt %s failed: %s", attempt + 1, exc)
            if attempt < 2:
                time.sleep(2**attempt)
    if snapshot["source"] == "fallback":
        logging.warning("Using offline FX %s", RATES)
    path = folder("raw", day) / "fx.json"
    path.write_text(json.dumps(snapshot), encoding="utf8")
    return str(path)
