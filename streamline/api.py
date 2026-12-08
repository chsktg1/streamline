"""FastAPI surface: ingest events, read processed state and the DLQ.

- POST /events validates the payload, publishes to Kafka (acks=all,
  idempotent producer) and returns 202 with the broker ack. The event is
  processed asynchronously by the worker; poll GET /events/{event_id} for
  its status.
- GET /events/{event_id} — processed record, or 404 while not yet applied.
- GET /orders/{order_id} — order projection with reservations and shipments.
- GET /dlq — dead-lettered events with their final error and attempt count.
- GET /health — broker + database reachability.
"""

from __future__ import annotations

from uuid import UUID

from fastapi import FastAPI, HTTPException
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient
from pydantic import ValidationError

from . import config, store
from .events import DomainEvent, EventType
from .producer import make_producer, publish

app = FastAPI(title="Streamline", version="0.1.0")
_producer: KafkaProducer | None = None


def get_producer() -> KafkaProducer:
    global _producer
    if _producer is None:
        _producer = make_producer()
    return _producer


@app.on_event("startup")
def startup() -> None:
    store.init_schema()


@app.get("/health")
def health() -> dict:
    db_ok = False
    try:
        with store.connect() as conn:
            conn.execute("SELECT 1")
        db_ok = True
    except Exception:  # noqa: BLE001 - health endpoint reports, never raises
        db_ok = False
    broker_ok = False
    try:
        # bootstrap_connected() is unreliable in kafka-python (the bootstrap
        # connection is closed after metadata fetch), so ask for the topic
        # list instead — it fails only when the broker is unreachable.
        admin = KafkaAdminClient(bootstrap_servers=config.BROKER,
                                 request_timeout_ms=5000)
        admin.list_topics()
        admin.close()
        broker_ok = True
    except Exception:  # noqa: BLE001
        broker_ok = False
    return {"status": "ok" if db_ok and broker_ok else "degraded",
            "database": db_ok, "broker": broker_ok}


@app.post("/events", status_code=202)
def ingest_event(event: DomainEvent) -> dict:
    try:
        # 422 on a bad payload, before anything is published. Raised here
        # (not during request parsing), so it must be converted explicitly.
        # errors() can carry non-serializable context, so strip it down.
        event.validate_payload()
    except ValidationError as exc:
        raise HTTPException(status_code=422, detail=[
            {"loc": list(err["loc"]), "msg": err["msg"], "type": err["type"]}
            for err in exc.errors(include_url=False)
        ])
    ack = publish(get_producer(), event)
    return {"status": "accepted", **ack}


@app.get("/events/{event_id}")
def event_status(event_id: UUID) -> dict:
    with store.connect() as conn:
        row = store.get_event_status(conn, event_id)
    if row is None:
        raise HTTPException(status_code=404, detail="event not processed yet")
    return row


@app.get("/orders/{order_id}")
def order_status(order_id: str) -> dict:
    with store.connect() as conn:
        row = store.get_order(conn, order_id)
    if row is None:
        raise HTTPException(status_code=404, detail="order not found")
    return row


@app.get("/dlq")
def dead_letters(limit: int = 50) -> dict:
    with store.connect() as conn:
        rows = store.list_dead_letters(conn, limit=limit)
    return {"dead_letters": rows, "count": len(rows)}
