import psycopg
from fastapi import HTTPException
from psycopg.rows import dict_row

from include.finflow.config import connect


def query(statement, params=()):
    try:
        with connect() as conn, conn.cursor(row_factory=dict_row) as cur:
            return cur.execute(statement, params).fetchall()
    except psycopg.Error as exc:
        raise HTTPException(503, "Warehouse unavailable") from exc
