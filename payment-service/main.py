import os
import threading
from contextlib import asynccontextmanager
from pathlib import Path

from fastapi import FastAPI, HTTPException
from fastapi.middleware.cors import CORSMiddleware
from psycopg.rows import dict_row
from psycopg_pool import ConnectionPool
from pydantic import BaseModel, Field

from common.db import apply_schema, connect, make_logger
from common.events import make_event
from common.kafka import EventProducer, run_consumer
from common.outbox import add_to_outbox, already_processed, run_relay

SERVICE = "payment-service"
DB_DSN = os.getenv("DB_DSN", "postgresql://postgres:postgres@payments-db:5432/payments_db")
HERE = Path(__file__).resolve().parent
log = make_logger(SERVICE)

pool = ConnectionPool(DB_DSN, min_size=1, max_size=10, kwargs={"autocommit": True, "row_factory": dict_row},
                      check=ConnectionPool.check_connection, open=False)


def charge(cur, event):
    order_id, customer, amount = event["orderId"], event["customer"], event["total"]
    cur.execute(
        "UPDATE wallets SET balance = balance - %s, updated_at = now() "
        "WHERE customer = %s AND balance >= %s RETURNING balance",
        (amount, customer, amount),
    )
    row = cur.fetchone()
    if row is not None:
        cur.execute("INSERT INTO payments (order_id, customer, amount, status) VALUES (%s, %s, %s, 'CHARGED')",
                    (order_id, customer, amount))
        add_to_outbox(cur, make_event("PaymentCompleted", order_id, customer=customer, amount=amount,
                                      address=event["address"]))
        log(f"order {order_id}: charged {amount} KZT from {customer}, balance left {row[0]}")
        return
    cur.execute("SELECT balance FROM wallets WHERE customer = %s", (customer,))
    wallet = cur.fetchone()
    reason = f"у клиента {customer} нет кошелька" if wallet is None else f"недостаточно денег: на счету {wallet[0]} ₸, нужно {amount} ₸"
    cur.execute("INSERT INTO payments (order_id, customer, amount, status, reason) VALUES (%s, %s, %s, 'FAILED', %s)",
                (order_id, customer, amount, reason))
    add_to_outbox(cur, make_event("PaymentFailed", order_id, customer=customer, amount=amount, reason=reason))
    log(f"order {order_id}: payment failed - {reason}")


ACTIONS = {"OrderAccepted": charge}


def handle(conn, event):
    action = ACTIONS.get(event["eventType"])
    if action is None:
        return
    with conn.transaction(), conn.cursor() as cur:
        if already_processed(cur, event["eventId"]):
            log(f"duplicate event {event['eventId']} skipped")
            return
        action(cur, event)


@asynccontextmanager
async def lifespan(app):
    with connect(DB_DSN, log) as conn:
        apply_schema(conn, HERE / "schema.sql")
    pool.open()
    producer = EventProducer()
    threading.Thread(target=run_relay, args=(DB_DSN, producer, log), daemon=True).start()
    threading.Thread(target=run_consumer, args=(SERVICE, ["restaurant"], handle, DB_DSN, log),
                     daemon=True).start()
    log("REST API ready on port 8000 (8001 outside)")
    yield
    pool.close()


app = FastAPI(title="Payment Service", description="Food delivery: customer wallets and payments", lifespan=lifespan)
app.add_middleware(CORSMiddleware, allow_origins=["*"], allow_methods=["*"], allow_headers=["*"])


class TopUp(BaseModel):
    amount: int = Field(gt=0, le=1_000_000)


@app.get("/wallets")
def list_wallets():
    with pool.connection() as conn:
        return conn.execute("SELECT customer, balance FROM wallets ORDER BY customer").fetchall()


@app.get("/wallets/{customer}")
def get_wallet(customer: str):
    with pool.connection() as conn:
        row = conn.execute("SELECT customer, balance FROM wallets WHERE customer = %s", (customer,)).fetchone()
    if row is None:
        raise HTTPException(status_code=404, detail="Wallet not found")
    return row


@app.post("/wallets/{customer}/topup")
def top_up(customer: str, body: TopUp):
    with pool.connection() as conn:
        row = conn.execute(
            "INSERT INTO wallets (customer, balance) VALUES (%s, %s) "
            "ON CONFLICT (customer) DO UPDATE SET balance = wallets.balance + EXCLUDED.balance, updated_at = now() "
            "RETURNING customer, balance",
            (customer, body.amount),
        ).fetchone()
    log(f"wallet of {customer} topped up by {body.amount}, balance {row['balance']}")
    return row
