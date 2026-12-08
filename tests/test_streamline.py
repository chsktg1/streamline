"""Integration tests for Streamline against a real Redpanda broker and a real
PostgreSQL 16 database. Every test publishes through Kafka and asserts on
PostgreSQL state (and vice versa for the DLQ tests).

Topics are assigned per pytest session by the conftest fixtures, which mutate
streamline.config — tests read config.MAIN_TOPIC / config.DLQ_TOPIC at call
time, never from a second import of conftest (that would generate a different
run id).
"""

from __future__ import annotations

import json
import time
import uuid

import pytest
from fastapi.testclient import TestClient
from kafka import KafkaConsumer

from streamline import config, store
from streamline.api import app
from streamline.events import EventType, new_event
from streamline.producer import publish, publish_raw
from tests.conftest import (
    count_processed,
    unique_order,
    wait_dead_lettered,
    wait_processed,
)


def _order_created(order_id: str, total: str = "149.97") -> dict:
    return {
        "order_id": order_id,
        "customer_id": "cust-42",
        "items": [
            {"sku": "SHOE-001", "qty": 2, "price": "59.99"},
            {"sku": "SOCK-007", "qty": 1, "price": "29.99"},
        ],
        "total": total,
        "currency": "USD",
    }


def test_order_created_end_to_end(producer, db, worker):
    order_id = unique_order("ord-e2e")
    event = new_event(EventType.ORDER_CREATED, _order_created(order_id))
    ack = publish(producer, event)
    assert ack["topic"] == config.MAIN_TOPIC and ack["offset"] >= 0
    wait_processed(db, event.event_id)
    row = store.get_order(db, order_id)
    assert row is not None
    assert row["customer_id"] == "cust-42"
    assert row["total"] == "149.97"
    assert row["status"] == "CREATED"


def test_duplicate_event_applied_once(producer, db, worker):
    order_id = unique_order("ord-dup")
    event = new_event(EventType.ORDER_CREATED, _order_created(order_id))
    publish(producer, event)
    publish(producer, event)  # redelivery: same event_id, same payload
    wait_processed(db, event.event_id)
    time.sleep(1.0)  # let the redelivery be consumed too
    assert count_processed(db, str(event.event_id)) == 1
    rows = db.execute(
        "SELECT COUNT(*) FROM orders WHERE order_id = %s", (order_id,)
    ).fetchone()[0]
    assert rows == 1


def test_inventory_reservation_updates_order(producer, db, worker):
    order_id = unique_order("ord-inv")
    created = new_event(EventType.ORDER_CREATED, _order_created(order_id))
    publish(producer, created)
    wait_processed(db, created.event_id)
    reserved = new_event(EventType.INVENTORY_RESERVED, {
        "order_id": order_id, "sku": "SHOE-001", "qty": 2, "warehouse": "WH-OH-1",
    })
    publish(producer, reserved)
    wait_processed(db, reserved.event_id)
    row = store.get_order(db, order_id)
    assert row["status"] == "RESERVED"
    assert row["reservations"] == [
        {"sku": "SHOE-001", "qty": 2, "warehouse": "WH-OH-1"}
    ]


def test_shipment_update_full_chain(producer, db, worker):
    order_id = unique_order("ord-ship")
    for event_type, payload in [
        (EventType.ORDER_CREATED, _order_created(order_id)),
        (EventType.INVENTORY_RESERVED, {
            "order_id": order_id, "sku": "SHOE-001", "qty": 2,
            "warehouse": "WH-OH-1"}),
        (EventType.SHIPMENT_UPDATED, {
            "order_id": order_id, "shipment_id": f"shp-{order_id}",
            "status": "IN_TRANSIT", "carrier": "UPS",
            "tracking_no": "1Z999AA10123456784"}),
    ]:
        event = new_event(event_type, payload)
        publish(producer, event)
        wait_processed(db, event.event_id)
    row = store.get_order(db, order_id)
    assert row["status"] == "SHIPPED_IN_TRANSIT"
    assert row["shipments"] == [{
        "shipment_id": f"shp-{order_id}", "status": "IN_TRANSIT",
        "carrier": "UPS", "tracking_no": "1Z999AA10123456784",
    }]


def test_duplicate_shipment_update_is_single_row(producer, db, worker):
    order_id = unique_order("ord-dupship")
    created = new_event(EventType.ORDER_CREATED, _order_created(order_id))
    publish(producer, created)
    wait_processed(db, created.event_id)
    shipped = new_event(EventType.SHIPMENT_UPDATED, {
        "order_id": order_id, "shipment_id": f"shp-{order_id}",
        "status": "DELIVERED", "carrier": "FedEx",
        "tracking_no": "784512369874"})
    publish(producer, shipped)
    publish(producer, shipped)  # replay of the same shipment update
    wait_processed(db, shipped.event_id)
    time.sleep(1.0)
    rows = db.execute(
        "SELECT COUNT(*) FROM shipments WHERE shipment_id = %s",
        (f"shp-{order_id}",)).fetchone()[0]
    assert rows == 1
    assert count_processed(db, str(shipped.event_id)) == 1


def test_poison_unparseable_message_goes_to_dlq(producer, db, worker):
    event_id = uuid.uuid4()
    publish_raw(
        producer, topic=config.MAIN_TOPIC, key="ord-poison",
        value=b"{not valid json",
        headers=[("event_id", str(event_id).encode())],
    )
    dlq = wait_dead_lettered(db, event_id)
    assert dlq["attempts"] == 3
    assert dlq["topic"] == config.MAIN_TOPIC
    attempts = db.execute(
        "SELECT COUNT(*) FROM processing_attempts WHERE event_id = %s",
        (str(event_id),)).fetchone()[0]
    assert attempts == 3
    # And the raw record is on the DLQ topic too.
    consumer = KafkaConsumer(
        config.DLQ_TOPIC, bootstrap_servers="localhost:9092",
        group_id=f"dlq-check-{uuid.uuid4().hex[:6]}",
        auto_offset_reset="earliest", enable_auto_commit=False,
        consumer_timeout_ms=15000)
    found = [m for m in consumer if m.value == b"{not valid json"]
    consumer.close()
    assert found, "poison record not found on DLQ topic"


def test_invalid_payload_goes_to_dlq(producer, db, worker):
    # Valid JSON and event envelope, but the payload fails its schema
    # (negative quantity on an inventory reservation).
    event_id = uuid.uuid4()
    body = json.dumps({
        "event_id": str(event_id), "event_type": "inventory.reserved",
        "occurred_at": "2026-12-08T14:00:00+00:00",
        "payload": {"order_id": unique_order("ord-bad"), "sku": "SHOE-001",
                    "qty": -5, "warehouse": "WH-OH-1"},
    }).encode()
    publish_raw(producer, topic=config.MAIN_TOPIC, key="ord-bad", value=body,
                headers=[("event_id", str(event_id).encode())])
    dlq = wait_dead_lettered(db, event_id)
    assert dlq["attempts"] == 3
    assert "qty" in dlq["error"]
    assert count_processed(db, str(event_id)) == 0


def test_consumer_keeps_going_after_poison(producer, db, worker):
    poison_id = uuid.uuid4()
    publish_raw(producer, topic=config.MAIN_TOPIC, key="ord-poison2",
                value=b"\xff\xfe broken",
                headers=[("event_id", str(poison_id).encode())])
    wait_dead_lettered(db, poison_id)
    # A good event published after the poison must still be processed.
    order_id = unique_order("ord-after")
    event = new_event(EventType.ORDER_CREATED, _order_created(order_id))
    publish(producer, event)
    wait_processed(db, event.event_id)
    assert store.get_order(db, order_id) is not None


def test_api_ingest_and_status(producer, db, worker):
    order_id = unique_order("ord-api")
    with TestClient(app) as client:
        resp = client.post("/events", json={
            "event_type": "order.created",
            "payload": _order_created(order_id),
        })
        assert resp.status_code == 202, resp.text
        ack = resp.json()
        assert ack["topic"] == config.MAIN_TOPIC
        event_id = ack["event_id"]
        # Poll until the worker applies it.
        for _ in range(60):
            status = client.get(f"/events/{event_id}")
            if status.status_code == 200:
                break
            time.sleep(0.5)
        assert status.status_code == 200, status.text
        assert status.json()["order_id"] == order_id
        assert status.json()["status"] == "processed"
        order = client.get(f"/orders/{order_id}")
        assert order.status_code == 200
        assert order.json()["total"] == "149.97"


def test_api_rejects_invalid_payload():
    with TestClient(app) as client:
        resp = client.post("/events", json={
            "event_type": "order.created",
            "payload": {"order_id": "x", "customer_id": "c",
                        "items": [], "total": "0"},
        })
        assert resp.status_code == 422  # empty items + non-positive total


def test_api_dlq_listing(producer, db, worker):
    event_id = uuid.uuid4()
    publish_raw(producer, topic=config.MAIN_TOPIC, key="ord-dlqapi",
                value=b"nope", headers=[("event_id", str(event_id).encode())])
    wait_dead_lettered(db, event_id)
    with TestClient(app) as client:
        resp = client.get("/dlq")
        assert resp.status_code == 200
        rows = resp.json()["dead_letters"]
        assert any(r["event_id"] == str(event_id) for r in rows)


def test_health_endpoint():
    with TestClient(app) as client:
        resp = client.get("/health")
        assert resp.status_code == 200
        body = resp.json()
        assert body["database"] is True
        assert body["broker"] is True
