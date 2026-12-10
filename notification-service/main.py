import os
from pathlib import Path

from common.db import apply_schema, connect, make_logger
from common.kafka import run_consumer
from common.outbox import already_processed

SERVICE = "notification-service"
DB_DSN = os.getenv("DB_DSN", "postgresql://postgres:postgres@notifications-db:5432/notifications_db")
HERE = Path(__file__).resolve().parent
log = make_logger(SERVICE)

TEMPLATES = {
    "OrderPlaced": lambda e: f"Заказ #{e['orderId']} оформлен на {e['total']} ₸",
    "OrderAccepted": lambda e: f"Ресторан подтвердил заказ #{e['orderId']}, блюда зарезервированы",
    "OrderRejected": lambda e: f"Ресторан отменил заказ #{e['orderId']}: {e['reason']}. Деньги не списывались",
    "PaymentCompleted": lambda e: f"Оплата {e['amount']} ₸ за заказ #{e['orderId']} прошла",
    "PaymentFailed": lambda e: f"Оплата заказа #{e['orderId']} не прошла: {e['reason']}",
    "CourierAssigned": lambda e: f"Курьер {e['courier']} везёт заказ #{e['orderId']}",
    "OrderDelivered": lambda e: f"Заказ #{e['orderId']} доставлен. Приятного аппетита!",
}


def handle(conn, event):
    template = TEMPLATES.get(event["eventType"])
    if template is None:
        return
    message = template(event)
    with conn.transaction(), conn.cursor() as cur:
        if already_processed(cur, event["eventId"]):
            log(f"duplicate event {event['eventId']} skipped")
            return
        cur.execute("INSERT INTO notifications (order_id, customer, event_type, message) VALUES (%s, %s, %s, %s)",
                    (event["orderId"], event.get("customer"), event["eventType"], message))
    log(f"saved: {message}")


def main():
    with connect(DB_DSN, log) as conn:
        apply_schema(conn, HERE / "schema.sql")
    run_consumer(SERVICE, ["orders", "payments", "restaurant", "delivery"], handle, DB_DSN, log)


if __name__ == "__main__":
    main()
