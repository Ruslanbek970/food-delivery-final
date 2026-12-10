import os
import threading
import time
from pathlib import Path

from psycopg.types.json import Jsonb

from common.db import apply_schema, connect, make_logger
from common.events import make_event
from common.kafka import EventProducer, run_consumer
from common.outbox import add_to_outbox, already_processed, run_relay

SERVICE = "restaurant-service"
DB_DSN = os.getenv("DB_DSN", "postgresql://postgres:postgres@restaurant-db:5432/restaurant_db")
COOKING_SECONDS = float(os.getenv("COOKING_SECONDS", "2"))
HERE = Path(__file__).resolve().parent
log = make_logger(SERVICE)


class OutOfStock(Exception):
    pass


def reserve(cur, items):
    for item in sorted(items, key=lambda i: i["dish"]):
        cur.execute("UPDATE dishes SET stock = stock - %s WHERE name = %s AND stock >= %s RETURNING stock",
                    (item["qty"], item["dish"], item["qty"]))
        if cur.fetchone() is None:
            cur.execute("SELECT stock FROM dishes WHERE name = %s", (item["dish"],))
            row = cur.fetchone()
            if row is None:
                raise OutOfStock(f"блюдо '{item['dish']}' здесь не готовят")
            raise OutOfStock(f"закончилось '{item['dish']}': осталось {row[0]}, нужно {item['qty']}")


def accept(cur, event):
    order_id, items = event["orderId"], event["items"]
    try:
        with cur.connection.transaction():
            reserve(cur, items)
    except OutOfStock as e:
        cur.execute("INSERT INTO kitchen_tickets (order_id, items, status, reason) VALUES (%s, %s, 'REJECTED', %s)",
                    (order_id, Jsonb(items), str(e)))
        add_to_outbox(cur, make_event("OrderRejected", order_id, customer=event["customer"], reason=str(e)))
        log(f"order {order_id}: rejected - {e}")
        return
    cur.execute("INSERT INTO kitchen_tickets (order_id, items, status) VALUES (%s, %s, 'ACCEPTED')",
                (order_id, Jsonb(items)))
    add_to_outbox(cur, make_event("OrderAccepted", order_id, customer=event["customer"], items=items,
                                  total=event["total"], address=event["address"]))
    log(f"order {order_id}: dishes reserved, " + ", ".join(f"{i['qty']} x {i['dish']}" for i in items))


def release(cur, event):
    order_id = event["orderId"]
    cur.execute("UPDATE kitchen_tickets SET status = 'RELEASED', reason = %s "
                "WHERE order_id = %s AND status = 'ACCEPTED' RETURNING items", (event["reason"], order_id))
    row = cur.fetchone()
    if row is None:
        log(f"order {order_id}: nothing to release")
        return
    for item in sorted(row[0], key=lambda i: i["dish"]):
        cur.execute("UPDATE dishes SET stock = stock + %s WHERE name = %s", (item["qty"], item["dish"]))
    log(f"order {order_id}: payment failed, dishes returned to stock (compensation)")


ACTIONS = {"OrderPlaced": accept, "PaymentFailed": release}


def handle(conn, event):
    action = ACTIONS.get(event["eventType"])
    if action is None:
        return
    if action is accept:
        time.sleep(COOKING_SECONDS)
    with conn.transaction(), conn.cursor() as cur:
        if already_processed(cur, event["eventId"]):
            log(f"duplicate event {event['eventId']} skipped")
            return
        action(cur, event)


def main():
    with connect(DB_DSN, log) as conn:
        apply_schema(conn, HERE / "schema.sql")
    producer = EventProducer()
    threading.Thread(target=run_relay, args=(DB_DSN, producer, log), daemon=True).start()
    run_consumer(SERVICE, ["orders", "payments"], handle, DB_DSN, log)


if __name__ == "__main__":
    main()
