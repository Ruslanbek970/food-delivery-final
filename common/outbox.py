import time

from psycopg.types.json import Jsonb

from .db import DB_ERRORS, connect
from .events import TOPIC_OF


def already_processed(cur, event_id):
    cur.execute("INSERT INTO processed_events (event_id) VALUES (%s) ON CONFLICT DO NOTHING", (event_id,))
    return cur.rowcount == 0


def add_to_outbox(cur, event):
    cur.execute(
        "INSERT INTO outbox (event_id, topic, event_key, event_type, payload) VALUES (%s, %s, %s, %s, %s)",
        (event["eventId"], TOPIC_OF[event["eventType"]], str(event["orderId"]), event["eventType"], Jsonb(event)),
    )


def relay_once(conn, producer, log):
    with conn.transaction():
        rows = conn.execute(
            "SELECT id, topic, event_key, payload FROM outbox WHERE published_at IS NULL "
            "ORDER BY id LIMIT 500 FOR UPDATE SKIP LOCKED"
        ).fetchall()
        if not rows:
            return 0
        for _, topic, key, event in rows:
            producer.send(topic, key, event)
        producer.flush()
        conn.execute("UPDATE outbox SET published_at = now() WHERE id = ANY(%s)", ([r[0] for r in rows],))
    for _, topic, _, event in rows:
        log(f"PUBLISH -> {topic}: {event['eventType']} (order {event['orderId']})")
    return len(rows)


def run_relay(dsn, producer, log):
    conn = connect(dsn, log)
    while True:
        try:
            if relay_once(conn, producer, log) == 0:
                time.sleep(0.3)
        except DB_ERRORS:
            log("outbox relay: database error, retry in 3 s")
            time.sleep(3)
            conn = connect(dsn, log)
        except Exception as e:
            log(f"outbox relay: {e}, retry in 3 s")
            time.sleep(3)
