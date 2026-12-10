import uuid
from datetime import datetime, timezone

TOPIC_OF = {
    "OrderPlaced": "orders",
    "PaymentCompleted": "payments",
    "PaymentFailed": "payments",
    "OrderAccepted": "restaurant",
    "OrderRejected": "restaurant",
    "CourierAssigned": "delivery",
    "OrderDelivered": "delivery",
}


def make_event(event_type, order_id, **fields):
    return {
        "eventId": str(uuid.uuid4()),
        "eventType": event_type,
        "orderId": order_id,
        "occurredAt": datetime.now(timezone.utc).isoformat(),
        **fields,
    }
