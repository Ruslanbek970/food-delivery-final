import time
from pathlib import Path

import psycopg

DB_ERRORS = (psycopg.OperationalError, psycopg.InterfaceError)


def make_logger(service):
    def log(msg):
        print(f"[{service}] {msg}", flush=True)
    return log


def connect(dsn, log):
    while True:
        try:
            return psycopg.connect(dsn, autocommit=True)
        except psycopg.OperationalError:
            log("waiting for database...")
            time.sleep(2)


def apply_schema(conn, path):
    sql = Path(path).read_text(encoding="utf-8")
    with conn.transaction():
        conn.execute("SELECT pg_advisory_xact_lock(42)")
        conn.execute(sql)
