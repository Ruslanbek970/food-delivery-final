import os
import threading
from pathlib import Path

from common.db import DB_ERRORS, apply_schema, connect, make_logger
from common.events import make_event
from common.kafka import EventProducer, run_consumer
from common.outbox import add_to_outbox, already_processed, run_relay

SERVICE = "courier-service"
DB_DSN = os.getenv("DB_DSN", "postgresql://postgres:postgres@delivery-db:5432/delivery_db")
DELIVERY_SECONDS = float(os.getenv("DELIVERY_SECONDS", "10"))
HERE = Path(__file__).resolve().parent
log = make_logger(SERVICE)


class NoFreeCourier(Exception):
    def __str__(self):
        return "all couriers are busy"


def handle(conn, event):
    if event["eventType"] != "PaymentCompleted":
        return
    order_id, address = event["orderId"], event["address"]
    with conn.transaction(), conn.cursor() as cur:
        if already_processed(cur, event["eventId"]):
            log(f"duplicate event {event['eventId']} skipped")
            return
        cur.execute("SELECT id, name FROM couriers WHERE status = 'FREE' ORDER BY id LIMIT 1 FOR UPDATE SKIP LOCKED")
        row = cur.fetchone()
        if row is None:
            raise NoFreeCourier()
        courier_id, courier_name = row
        cur.execute("UPDATE couriers SET status = 'BUSY' WHERE id = %s", (courier_id,))
        cur.execute("INSERT INTO deliveries (order_id, courier_id, address, status) VALUES (%s, %s, %s, 'ASSIGNED')",
                    (order_id, courier_id, address))
        add_to_outbox(cur, make_event("CourierAssigned", order_id, courier=courier_name, address=address))
    log(f"order {order_id}: courier {courier_name} assigned")
    schedule_delivery(order_id)


def schedule_delivery(order_id, delay=DELIVERY_SECONDS):
    threading.Timer(delay, finish_delivery, args=(order_id,)).start()


def finish_delivery(order_id):
    try:
        with connect(DB_DSN, log) as conn, conn.transaction(), conn.cursor() as cur:
            cur.execute("UPDATE deliveries SET status = 'DELIVERED', delivered_at = now() "
                        "WHERE order_id = %s AND status = 'ASSIGNED' RETURNING courier_id", (order_id,))
            row = cur.fetchone()
            if row is None:
                return
            cur.execute("UPDATE couriers SET status = 'FREE' WHERE id = %s RETURNING name", (row[0],))
            courier_name = cur.fetchone()[0]
            add_to_outbox(cur, make_event("OrderDelivered", order_id, courier=courier_name))
        log(f"order {order_id}: delivered by {courier_name}, courier is FREE again")
    except DB_ERRORS:
        log(f"order {order_id}: database error while finishing delivery, retry in 3 s")
        schedule_delivery(order_id, delay=3)


def main():
    with connect(DB_DSN, log) as conn:
        apply_schema(conn, HERE / "schema.sql")
        for (order_id,) in conn.execute("SELECT order_id FROM deliveries WHERE status = 'ASSIGNED'").fetchall():
            schedule_delivery(order_id, delay=3)
    producer = EventProducer()
    threading.Thread(target=run_relay, args=(DB_DSN, producer, log), daemon=True).start()
    run_consumer(SERVICE, ["payments"], handle, DB_DSN, log, retry_on=(NoFreeCourier,))


if __name__ == "__main__":
    main()
