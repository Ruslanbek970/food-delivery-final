import json
import os
import time
from pathlib import Path

import requests
from confluent_kafka import Consumer, Producer
from confluent_kafka.schema_registry import SchemaRegistryClient, record_subject_name_strategy
from confluent_kafka.schema_registry.avro import AvroDeserializer, AvroSerializer
from confluent_kafka.schema_registry.error import SchemaRegistryError
from confluent_kafka.serialization import MessageField, SerializationContext

from .db import DB_ERRORS, connect

BOOTSTRAP = os.getenv("KAFKA_BOOTSTRAP", "kafka-1:9092,kafka-2:9092,kafka-3:9092")
SCHEMA_REGISTRY_URL = os.getenv("SCHEMA_REGISTRY_URL", "http://schema-registry:8081")
SCHEMAS_DIR = Path(os.getenv("SCHEMAS_DIR", Path(__file__).resolve().parent.parent / "schemas"))
DEAD_LETTER_TOPIC = "dead-letter"


def registry_client():
    return SchemaRegistryClient({"url": SCHEMA_REGISTRY_URL})


def is_temporary(error):
    if isinstance(error, requests.exceptions.RequestException):
        return True
    return isinstance(error, SchemaRegistryError) and error.http_status_code >= 500


def load_schemas():
    schemas = {}
    for path in sorted(SCHEMAS_DIR.glob("*.avsc")):
        text = path.read_text(encoding="utf-8")
        schemas[json.loads(text)["name"]] = text
    return schemas


class EventProducer:
    def __init__(self, registry=None):
        self.producer = Producer({
            "bootstrap.servers": BOOTSTRAP,
            "acks": "all",
            "enable.idempotence": True,
            "linger.ms": 5,
        })
        registry = registry or registry_client()
        self.serializers = {
            name: AvroSerializer(registry, schema, conf={"subject.name.strategy": record_subject_name_strategy})
            for name, schema in load_schemas().items()
        }
        self.errors = []

    def send(self, topic, key, event):
        value = self.serializers[event["eventType"]](event, SerializationContext(topic, MessageField.VALUE))
        self.producer.produce(topic, key=key.encode(), value=value, on_delivery=self._on_delivery)

    def _on_delivery(self, err, msg):
        if err is not None:
            self.errors.append(err)

    def flush(self, timeout=15):
        not_delivered = self.producer.flush(timeout)
        errors, self.errors = self.errors, []
        if not_delivered or errors:
            reason = errors[0] if errors else f"{not_delivered} message(s) without acknowledgement"
            raise RuntimeError(f"Kafka did not confirm the batch: {reason}")


def commit(consumer, msg, log):
    try:
        consumer.commit(message=msg, asynchronous=False)
    except Exception as e:
        log(f"commit failed, the event will be redelivered: {e}")


def send_to_dead_letter(producer, msg, service, error, log):
    headers = [
        ("source-topic", msg.topic().encode()),
        ("source-partition", str(msg.partition()).encode()),
        ("source-offset", str(msg.offset()).encode()),
        ("failed-in", service.encode()),
        ("error", str(error)[:500].encode()),
    ]
    while True:
        producer.produce(DEAD_LETTER_TOPIC, key=msg.key(), value=msg.value(), headers=headers)
        if producer.flush(10) == 0:
            log(f"DEAD LETTER <- {msg.topic()}[p{msg.partition()}@{msg.offset()}]: {error}")
            return
        log("dead-letter topic is not available, retry in 3 s")
        time.sleep(3)


def run_consumer(service, topics, handle, dsn, log, retry_on=(), registry=None, consumer=None, dlq_producer=None):
    conn = connect(dsn, log)
    consumer = consumer or Consumer({
        "bootstrap.servers": BOOTSTRAP,
        "group.id": service,
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    dlq_producer = dlq_producer or Producer({"bootstrap.servers": BOOTSTRAP, "acks": "all"})
    deserializer = AvroDeserializer(registry or registry_client())
    consumer.subscribe(topics)
    log(f"consumer group '{service}' subscribed to: {', '.join(topics)}")
    while True:
        msg = consumer.poll(1.0)
        if msg is None:
            continue
        if msg.error():
            log(f"kafka error: {msg.error()}")
            continue
        try:
            while True:
                try:
                    event = deserializer(msg.value(), SerializationContext(msg.topic(), MessageField.VALUE))
                    break
                except Exception as e:
                    if not is_temporary(e):
                        raise
                    log("schema registry is not available, retry in 3 s")
                    time.sleep(3)
            log(f"CONSUME <- {msg.topic()}[p{msg.partition()}@{msg.offset()}]: {event['eventType']} (order {event['orderId']})")
            while True:
                try:
                    handle(conn, event)
                    break
                except DB_ERRORS as e:
                    log(f"database error ({e.__class__.__name__}), retry in 3 s")
                    time.sleep(3)
                    conn = connect(dsn, log)
                except retry_on as e:
                    log(f"{e}, retry in 3 s")
                    time.sleep(3)
        except Exception as e:
            send_to_dead_letter(dlq_producer, msg, service, e, log)
        commit(consumer, msg, log)
