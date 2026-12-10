# Food Delivery: a high-load, event-driven system

Customers order food in a web page. The order goes through **kitchen → payment → courier** as a saga of events in an
Apache Kafka cluster. Five Python services each own a PostgreSQL database and never call each other directly.

![Architecture](docs/architecture.png)

## Services

| Service | Owns | Consumes (topic) | Publishes (topic) |
|---|---|---|---|
| **order-service** :8000 (UI + REST) | `orders_db` leader + **replica** | `payments`, `restaurant`, `delivery` | `OrderPlaced` → `orders` |
| **restaurant-service** (scalable) | `restaurant_db` | `orders`, `payments` | `OrderAccepted` / `OrderRejected` → `restaurant` |
| **payment-service** :8001 (wallet REST) | `payments_db` | `restaurant` | `PaymentCompleted` / `PaymentFailed` → `payments` |
| **courier-service** | `delivery_db` | `payments` | `CourierAssigned` / `OrderDelivered` → `delivery` |
| **notification-service** | `notifications_db` | all four topics | — |

Order status: `PLACED → ACCEPTED → PAID → ON_THE_WAY → DELIVERED`.
Failures: `PLACED → CANCELLED` (a dish is out of stock, no money taken) and `ACCEPTED → PAYMENT_FAILED`
(not enough money; the restaurant returns the reserved dishes to stock, the compensating step of the saga).

Infrastructure: 3 Kafka brokers (KRaft, replication factor 3, `min.insync.replicas=2`), Confluent Schema Registry (Avro),
Kafka UI, six PostgreSQL 16 instances (one of them a streaming replica).

## Run

Docker Desktop must be running.

```
docker compose up --build
```

| What | URL |
|---|---|
| Web app (order, wallet, live statuses, sales stats) | http://localhost:8000 |
| Order Service API docs (Swagger) | http://localhost:8000/docs |
| Payment Service API docs | http://localhost:8001/docs |
| Kafka UI (brokers, topics, Avro messages, consumer lag) | http://localhost:8080 |
| Schema Registry | http://localhost:8081/subjects |

Stop: `docker compose down` · Stop and delete all data: `docker compose down -v` · Show all databases: `.\scripts\show-dbs.ps1`

Test customers: `Ruslan` (30 000 ₸), `Bekzat` (15 000 ₸), `Aliya` (5 000 ₸).
Stock: plov 3 portions, sushi 0 (always rejected), the rest is plenty.

## Demo scenarios

**Saga, happy path.** Order a burger in the UI and watch the status go through all steps.
Logs: `docker compose logs -f order-service payment-service restaurant-service courier-service`.

**Out of stock.** Order sushi → `CANCELLED`, the wallet is not touched.

**Compensation.** Switch to `Aliya` and order for more than 5 000 ₸ → `ACCEPTED → PAYMENT_FAILED`; the restaurant
log shows the reserved dishes going back to stock (`kitchen_tickets.status = RELEASED`).

**Idempotency.** After an order, click "send the same request again": same `Idempotency-Key` → HTTP 200, same order.

**Race on the last portion.** Plov has 3 portions: `python scripts/load_test.py --orders 8 --dish plov`
→ exactly 3 delivered, 5 cancelled before any money is taken, stock never goes below 0.

**Replication and read-your-writes.**
```
docker exec orders-db psql -U postgres -c "SELECT client_addr, state, sent_lsn, replay_lsn, replay_lag FROM pg_stat_replication"
docker exec orders-db-replica psql -U postgres -d orders_db -c "SELECT pg_is_in_recovery(), pg_last_wal_replay_lsn()"
docker exec orders-db-replica psql -U postgres -d orders_db -c "INSERT INTO menu VALUES ('x','x',1)"
docker exec orders-db-replica psql -U postgres -c "SELECT pg_wal_replay_pause()"
```
After the pause, place an order: the UI shows "reading from the leader", because the replica has not reached the
client's LSN. `SELECT pg_wal_replay_resume()` brings reads back to the replica.

**Partitioning and indexes.**
```
docker exec orders-db psql -U postgres -d orders_db -f /scripts/seed-orders.sql
docker exec orders-db psql -U postgres -d orders_db -f /scripts/explain.sql
```
300 000 orders spread over monthly partitions; plans before/after the index, partition pruning, scatter/gather by id.

**Kafka replication and consensus.**
```
docker exec kafka-1 /opt/kafka/bin/kafka-metadata-quorum.sh --bootstrap-server kafka-1:9092 describe --status
docker exec kafka-1 /opt/kafka/bin/kafka-topics.sh --bootstrap-server kafka-1:9092 --describe --topic orders
docker compose stop kafka-2
```
With one broker down, orders keep flowing: leaders move, ISR shrinks to 2. Stop a second broker and writes stop
(fewer than `min.insync.replicas`), events wait in the outbox tables, orders stay `PLACED`.
`docker compose start kafka-2 kafka-3` and everything catches up.

**Schema evolution.** `python scripts/schema_evolution.py` asks Schema Registry whether four changes of the
`OrderPlaced` contract are backward compatible.

**Dead-letter queue.** `echo "not avro" | docker exec -i kafka-1 /opt/kafka/bin/kafka-console-producer.sh --bootstrap-server kafka-1:9092 --topic orders`
→ the message lands in topic `dead-letter`, consumers keep working.

**Database failure.** `docker compose stop restaurant-db`, place an order, `docker compose start restaurant-db`:
the restaurant retries the same event and does not commit its offset until the database is back.

**Load and scaling.**
```
python scripts/load_test.py --orders 60
docker compose up -d --scale restaurant-service=3
python scripts/load_test.py --orders 60
```
API latency (p50/p95/p99) and throughput, then the kitchen backlog. With three copies the consumer group splits the
3 partitions between them and the kitchen finishes about three times faster.

## Where each course topic lives

| Topic | Implementation |
|---|---|
| Foundations | 5 services, own DB per service, reliability (retries, idempotency, failover), scalability (partitions, replicas), maintainability (`common/` library, schemas in files) |
| Data models & queries | relational tables with constraints; order items as a JSONB document inside the order (aggregate stored together); declarative SQL; analytics query with `jsonb_array_elements` |
| Storage & retrieval | composite index `(customer, created_at DESC)`, partial index on unpublished outbox rows, `EXPLAIN ANALYZE` in `scripts/explain.sql`, analytics served from the replica (OLTP vs OLAP) |
| Encoding & evolution | REST in JSON, Kafka values in Avro with Schema Registry (`schemas/*.avsc`), BACKWARD compatibility, JSONB in the outbox |
| Replication | PostgreSQL single-leader async streaming replication; read-your-writes and monotonic reads via LSN; Kafka RF=3 |
| Partitioning | Kafka hash partitioning by `orderId`; PostgreSQL range partitioning of `orders` by month; local indexes → scatter/gather by id; scaling consumers by partitions |
| Transactions | local ACID transactions; atomic conditional updates for money and stock; `FOR UPDATE` and `FOR UPDATE SKIP LOCKED`; savepoint for all-or-nothing reservation; deadlock-free lock order; `CHECK` constraints |
| Distributed systems | partial failures (DB, broker, registry down), retries, outbox, at-least-once + idempotent consumers, DLQ, CAP choice of Kafka with `min.insync.replicas` |
| Consistency & consensus | eventual consistency between services; linearizable uniqueness of `Idempotency-Key` on the leader; KRaft (Raft) controller quorum and leader election; saga instead of 2PC |
| Event-driven architecture | events as facts, pub/sub with one consumer group per service, keys for ordering, transactional outbox, saga with compensation |

Database schemas: `order-service/schema.sql`, `payment-service/schema.sql`, `restaurant-service/schema.sql`,
`courier-service/schema.sql`, `notification-service/schema.sql`. Event contracts: `schemas/`.
