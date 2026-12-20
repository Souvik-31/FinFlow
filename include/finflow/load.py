from pathlib import Path

from .config import connect, sql


def load(summary):
    """Warehouse adapter: consume a staged batch and return its controls."""
    day = summary["batch_date"]
    with connect() as conn, conn.cursor() as cur:
        cur.execute(sql("schema"))
        cur.execute("""CREATE TEMP TABLE clean(
          txn_id text,customer_id text,merchant_id text,category text,occurred_at timestamptz,
          currency text,amount numeric(12,2),amount_usd numeric(12,2),transaction_date date
        ) ON COMMIT DROP""")
        cur.execute(
            "CREATE TEMP TABLE rejected(source_row int,rejection_reason text,payload jsonb) ON COMMIT DROP"
        )
        for table, file in [("clean", "valid.csv"), ("rejected", "quarantine.csv")]:
            with (
                (Path(summary["path"]) / file).open("rb") as stream,
                cur.copy(f"COPY {table} FROM STDIN WITH (FORMAT CSV, HEADER TRUE)") as copy,
            ):
                while chunk := stream.read(65536):
                    copy.write(chunk)
        cur.execute(
            """INSERT INTO dim_date
          SELECT d,extract(month from d),extract(year from d)
          FROM (SELECT %s::date d UNION SELECT transaction_date FROM clean) days
          ON CONFLICT(day) DO UPDATE SET month=excluded.month,year=excluded.year""",
            (day,),
        )
        cur.execute("""INSERT INTO dim_merchants SELECT DISTINCT merchant_id,category FROM clean
          ON CONFLICT(merchant_id) DO UPDATE SET category=excluded.category""")
        cur.execute("""INSERT INTO dim_customers SELECT customer_id,min(transaction_date)
          FROM clean GROUP BY customer_id ON CONFLICT(customer_id) DO UPDATE
          SET first_seen=least(dim_customers.first_seen,excluded.first_seen)""")
        cur.execute("DELETE FROM fact_transactions WHERE batch_date=%s", (day,))
        cur.execute("DELETE FROM quarantine_transactions WHERE batch_date=%s", (day,))
        cur.execute(
            """INSERT INTO fact_transactions
          SELECT %s,txn_id,occurred_at,transaction_date,merchant_id,customer_id,currency,amount,amount_usd
          FROM clean""",
            (day,),
        )
        cur.execute(
            """INSERT INTO quarantine_transactions
          SELECT %s,source_row,payload,rejection_reason FROM rejected""",
            (day,),
        )
    return summary
