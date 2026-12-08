# Streamline

A Kafka-backed event streaming pipeline for order / supply-chain events, in
Python 3.12 + FastAPI + PostgreSQL 16.

An ingest API validates domain events and publishes them to Kafka topics; a
consumer worker applies them idempotently into PostgreSQL, retries transient
failures with backoff, and dead-letters poison messages instead of blocking
the partition. Delivery is **at-least-once**; effects are **exactly-once**
via idempotent upserts keyed on the event id — the project does not claim
true exactly-once delivery, which Kafka does not offer.

## What it proves

- **Kafka producer** — `acks=all`, idempotent producer, record key =
  `order_id` so all events for one order land on one partition and keep
  per-order ordering. Event ids travel in a header as well as the body, so a
  poison record is identifiable even when its body is unparseable.
- **Idempotent consumer** — one database transaction records the event in
  `processed_events` *and* applies its domain effect; the event id is the
  primary key, so a redelivery is a no-op. The Kafka offset is committed
  only after the database transaction commits, so a crash replays the event
  and the dedupe key absorbs it.
- **Retry + dead-letter queue** — a failing record is retried 3 times with
  backoff (each attempt recorded in `processing_attempts`), then published to
  the `orders.events.dlq` topic and recorded in `dead_letter_events` with
  its final error. Processing continues with the next offset.
- **Order / supply-chain domain** — `order.created`,
  `inventory.reserved`, `shipment.updated`, projected into `orders`,
  `inventory_reservations`, and `shipments` tables, readable through the
  API or the CLI.

## Run it

Requires PostgreSQL 16 and a Kafka-API broker on `localhost:9092`
(verified against Redpanda 26.3.1, single node, dev mode).

```bash
python3 -m venv .venv && .venv/bin/pip install -r requirements.txt

# PostgreSQL must be reachable; DSN via STREAMLINE_DSN
# (default: host=/var/run/postgresql dbname=streamline user=root)
# Broker via STREAMLINE_BROKER (default: localhost:9092)

.venv/bin/python -m streamline.cli worker     # consumer worker
.venv/bin/uvicorn streamline.api:app --port 8000
```

```bash
curl -X POST localhost:8000/events -H 'Content-Type: application/json' -d '{
  "event_type": "order.created",
  "payload": {"order_id": "ORD-1", "customer_id": "cust-1",
              "items": [{"sku": "SHOE-001", "qty": 1, "price": "59.99"}],
              "total": "59.99", "currency": "USD"}}'
# -> {"status": "accepted", "event_id": "...", "topic": "orders.events",
#     "partition": 0, "offset": 0}

curl localhost:8000/orders/ORD-1   # order projection once the worker applies it
curl localhost:8000/dlq           # dead-lettered events, with final errors
python -m streamline.cli status <event_id>
python -m streamline.cli order <order_id>
```

## API

| Endpoint | Description |
| --- | --- |
| `POST /events` | Validate + publish one event; 202 with the broker ack, 422 on a bad payload |
| `GET /events/{event_id}` | Processed record, or 404 while not yet applied |
| `GET /orders/{order_id}` | Order projection with reservations and shipments |
| `GET /dlq` | Dead-lettered events with final error and attempt count |
| `GET /health` | Broker + database reachability |

## Tests

12 pytest integration tests against a **real Redpanda 26.3.1 broker** and a
**real PostgreSQL 16.16** database — no mocks, no SQLite, no in-memory
broker. The suite drops and recreates its own `streamline_test` database and
uses fresh topics and a fresh consumer group per run, so reruns start clean.

```bash
.venv/bin/python -m pytest -q
# 12 passed in 28.05s — verified twice, including once from a clean state
# (second run: 12 passed in 28.42s)
```

Coverage: end-to-end order creation, duplicate-event idempotency (same
event published twice → applied once), inventory reservation updating the
order, the full create → reserve → ship chain, duplicate shipment updates
staying a single row, unparseable and schema-invalid poison messages landing
in the DLQ topic *and* table after exactly 3 recorded attempts, the consumer
continuing after a poison message, API ingest + status polling, API 422 on
an invalid payload, DLQ listing via the API, and the health endpoint.

## Honest limits

- Single-node dev broker, no authentication or TLS on the API or Kafka; not
  a production deployment story.
- Retries are in-memory per record with fixed backoff; a worker restart
  resets the attempt count for the record it was holding (the event is
  replayed from its last committed offset and retried again).
- At-least-once delivery: a crash between the database commit and the offset
  commit replays the event — safe because of the dedupe key, but consumers
  of the read API should treat `processed_events` as the source of truth,
  not the Kafka offset.
- No schema registry: event schemas are validated in code (pydantic), so a
  producer running an older version can still publish a shape the consumer
  rejects — those records land in the DLQ, by design.
- Money is stored as `NUMERIC`, quantities are integers; no multi-currency
  conversion, no partial-shipment splitting, no inventory decrement against
  a stock ledger (reservations are recorded, stock is not held).
