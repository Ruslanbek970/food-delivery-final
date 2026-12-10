import os
import threading
import time
import uuid
from contextlib import asynccontextmanager
from pathlib import Path

import psycopg
from fastapi import FastAPI, Header, HTTPException, Response
from fastapi.responses import FileResponse
from psycopg.rows import dict_row
from psycopg.types.json import Jsonb
from psycopg_pool import ConnectionPool, PoolTimeout
from pydantic import BaseModel, Field

from common.db import apply_schema, connect, make_logger
from common.events import make_event
from common.kafka import EventProducer, run_consumer
from common.outbox import add_to_outbox, already_processed, run_relay

SERVICE = "order-service"
DB_DSN = os.getenv("DB_DSN", "postgresql://postgres:postgres@orders-db:5432/orders_db")
DB_REPLICA_DSN = os.getenv("DB_REPLICA_DSN", "postgresql://postgres:postgres@orders-db-replica:5432/orders_db")
HERE = Path(__file__).resolve().parent
log = make_logger(SERVICE)

TRANSITIONS = {
    "OrderAccepted": "ACCEPTED",
    "OrderRejected": "CANCELLED",
    "PaymentCompleted": "PAID",
    "PaymentFailed": "PAYMENT_FAILED",
    "CourierAssigned": "ON_THE_WAY",
    "OrderDelivered": "DELIVERED",
}
RANK = {
    "PLACED": 0,
    "ACCEPTED": 1, "CANCELLED": 1,
    "PAID": 2, "PAYMENT_FAILED": 2,
    "ON_THE_WAY": 3,
    "DELIVERED": 4,
}

leader = ConnectionPool(DB_DSN, min_size=2, max_size=20, kwargs={"autocommit": True, "row_factory": dict_row},
                        check=ConnectionPool.check_connection, open=False)
replica = ConnectionPool(DB_REPLICA_DSN, min_size=2, max_size=20, kwargs={"autocommit": True, "row_factory": dict_row},
                         check=ConnectionPool.check_connection, open=False)
replica_down_until = 0.0


def handle(conn, event):
    new_status = TRANSITIONS.get(event["eventType"])
    if new_status is None:
        return
    order_id = event["orderId"]
    with conn.transaction(), conn.cursor() as cur:
        if already_processed(cur, event["eventId"]):
            log(f"duplicate event {event['eventId']} skipped")
            return
        cur.execute("SELECT status FROM orders WHERE id = %s FOR UPDATE", (order_id,))
        row = cur.fetchone()
        if row is None:
            log(f"order {order_id} not found, event ignored")
            return
        old_status = row[0]
        if RANK[new_status] <= RANK[old_status]:
            log(f"order {order_id}: {old_status} -> {new_status} ignored (late event)")
            return
        note = event.get("reason")
        cur.execute(
            "UPDATE orders SET status = %(status)s, courier = COALESCE(%(courier)s, courier), "
            "note = COALESCE(note || ' · ' || %(note)s, %(note)s, note), updated_at = now() WHERE id = %(id)s",
            {"status": new_status, "courier": event.get("courier"), "note": note, "id": order_id},
        )
    log(f"order {order_id}: {old_status} -> {new_status}")


def read(sql, params=(), min_lsn=None, prefer_replica=True):
    global replica_down_until
    if prefer_replica and time.monotonic() >= replica_down_until:
        try:
            with replica.connection(timeout=1) as conn:
                state = conn.execute(
                    "SELECT pg_last_wal_replay_lsn()::text AS lsn, "
                    "(%(min)s::pg_lsn IS NULL OR pg_last_wal_replay_lsn() >= %(min)s::pg_lsn) AS fresh",
                    {"min": min_lsn},
                ).fetchone()
                if state["lsn"] is not None and state["fresh"]:
                    return conn.execute(sql, params).fetchall(), "replica", state["lsn"]
        except (psycopg.OperationalError, PoolTimeout):
            log("replica is not available, reading from the leader")
            replica_down_until = time.monotonic() + 5
    with leader.connection() as conn:
        rows = conn.execute(sql, params).fetchall()
        lsn = conn.execute("SELECT pg_current_wal_lsn()::text AS lsn").fetchone()["lsn"]
    return rows, "leader", lsn


def mark_source(response, source, lsn):
    response.headers["X-Read-From"] = source
    response.headers["X-LSN"] = lsn


@asynccontextmanager
async def lifespan(app):
    with connect(DB_DSN, log) as conn:
        apply_schema(conn, HERE / "schema.sql")
    leader.open()
    replica.open(wait=False)
    producer = EventProducer()
    threading.Thread(target=run_relay, args=(DB_DSN, producer, log), daemon=True).start()
    threading.Thread(target=run_consumer, args=(SERVICE, ["payments", "restaurant", "delivery"], handle, DB_DSN, log),
                     daemon=True).start()
    log("REST API ready on port 8000")
    yield
    leader.close()
    replica.close()


app = FastAPI(title="Order Service", description="Food delivery: orders, statuses and analytics", lifespan=lifespan)


class ItemIn(BaseModel):
    dish: str = Field(min_length=1)
    qty: int = Field(ge=1, le=20)


class OrderIn(BaseModel):
    customer: str = Field(min_length=1, max_length=50)
    address: str = Field(min_length=1, max_length=200)
    comment: str | None = Field(default=None, max_length=200)
    items: list[ItemIn] = Field(min_length=1, max_length=10)

    model_config = {"json_schema_extra": {"examples": [{
        "customer": "Ruslan", "address": "Almaty, Abay 10", "comment": "no onion",
        "items": [{"dish": "burger", "qty": 2}, {"dish": "shawarma", "qty": 1}],
    }]}}


@app.get("/", include_in_schema=False)
def index():
    return FileResponse(HERE / "static" / "index.html")


@app.get("/menu")
def get_menu(response: Response):
    rows, source, lsn = read("SELECT dish, title, price FROM menu ORDER BY price")
    mark_source(response, source, lsn)
    return rows


@app.post("/orders", status_code=201)
def create_order(order: OrderIn, response: Response, idempotency_key: str | None = Header(default=None)):
    key = idempotency_key or str(uuid.uuid4())
    quantities = {}
    for item in order.items:
        dish = item.dish.lower()
        quantities[dish] = quantities.get(dish, 0) + item.qty
    with leader.connection() as conn:
        with conn.transaction():
            prices = {r["dish"]: r["price"] for r in conn.execute(
                "SELECT dish, price FROM menu WHERE dish = ANY(%s)", (list(quantities),)).fetchall()}
            unknown = sorted(set(quantities) - set(prices))
            if unknown:
                raise HTTPException(status_code=422, detail=f"not on the menu: {', '.join(unknown)}")
            claimed = conn.execute("INSERT INTO idempotency_keys (key) VALUES (%s) ON CONFLICT DO NOTHING", (key,))
            if claimed.rowcount == 0:
                order_id = conn.execute("SELECT order_id FROM idempotency_keys WHERE key = %s", (key,)).fetchone()["order_id"]
                duplicate = True
            else:
                items = [{"dish": d, "qty": q, "price": prices[d]} for d, q in sorted(quantities.items())]
                total = sum(i["qty"] * i["price"] for i in items)
                order_id = conn.execute(
                    "INSERT INTO orders (customer, items, total, address, comment, status) "
                    "VALUES (%s, %s, %s, %s, %s, 'PLACED') RETURNING id",
                    (order.customer, Jsonb(items), total, order.address, order.comment),
                ).fetchone()["id"]
                conn.execute("UPDATE idempotency_keys SET order_id = %s WHERE key = %s", (order_id, key))
                with conn.cursor() as cur:
                    add_to_outbox(cur, make_event("OrderPlaced", order_id, customer=order.customer, items=items,
                                                  total=total, address=order.address, comment=order.comment))
                duplicate = False
        lsn = conn.execute("SELECT pg_current_wal_lsn()::text AS lsn").fetchone()["lsn"]
    mark_source(response, "leader", lsn)
    if duplicate:
        response.status_code = 200
        log(f"repeated request with Idempotency-Key {key}: order {order_id} already exists")
        return {"orderId": order_id, "duplicate": True, "lsn": lsn}
    log(f"order {order_id} saved as PLACED, OrderPlaced is in the outbox")
    return {"orderId": order_id, "status": "PLACED", "total": total, "duplicate": False, "lsn": lsn}


@app.get("/orders")
def list_orders(response: Response, customer: str, limit: int = 20, x_min_lsn: str | None = Header(default=None)):
    rows, source, lsn = read(
        "SELECT id, created_at, customer, items, total, address, comment, status, courier, note, updated_at "
        "FROM orders WHERE customer = %s ORDER BY created_at DESC LIMIT %s",
        (customer, min(limit, 1000)), min_lsn=x_min_lsn)
    mark_source(response, source, lsn)
    return rows


@app.get("/orders/{order_id}")
def get_order(order_id: int, response: Response, x_min_lsn: str | None = Header(default=None)):
    rows, source, lsn = read("SELECT * FROM orders WHERE id = %s", (order_id,), min_lsn=x_min_lsn)
    if not rows:
        raise HTTPException(status_code=404, detail="Order not found")
    mark_source(response, source, lsn)
    return rows[0]


@app.get("/stats")
def stats(response: Response, days: int = 30):
    rows, source, lsn = read(
        "SELECT i->>'dish' AS dish, sum((i->>'qty')::int) AS portions, "
        "sum((i->>'qty')::int * (i->>'price')::int) AS revenue "
        "FROM orders, jsonb_array_elements(items) AS i "
        "WHERE created_at >= now() - make_interval(days => %s) AND status = 'DELIVERED' "
        "GROUP BY 1 ORDER BY revenue DESC",
        (min(days, 365),))
    mark_source(response, source, lsn)
    return rows
