"""PostgreSQL access: schema setup and the idempotent apply step.

The core invariant lives in :func:`apply_event`: one database transaction
records the event in ``processed_events`` *and* applies its domain effect.
``processed_events.event_id`` is the primary key, so a redelivery of an
event that was already applied hits ``ON CONFLICT DO NOTHING`` and the whole
transaction becomes a no-op — exactly-once *effects* on top of at-least-once
*delivery*. The consumer only commits its Kafka offset after this transaction
commits, so a crash between the two replays the event, which is then deduped.
"""

from __future__ import annotations

import json
import os
from decimal import Decimal
from uuid import UUID

import psycopg
from psycopg import sql

from . import config
from .events import (
    InventoryReservedPayload,
    OrderCreatedPayload,
    ShipmentUpdatedPayload,
)

SCHEMA_PATH = os.path.join(os.path.dirname(__file__), "schema.sql")


def connect(dsn: str | None = None) -> psycopg.Connection:
    return psycopg.connect(dsn or config.DSN, autocommit=True)


def init_schema(dsn: str | None = None) -> None:
    with connect(dsn) as conn, open(SCHEMA_PATH, encoding="utf-8") as fh:
        conn.execute(fh.read())


def apply_event(
    conn: psycopg.Connection,
    *,
    event_id: UUID,
    event_type: str,
    order_id: str,
    topic: str,
    partition: int,
    offset: int,
    payload: dict,
) -> bool:
    """Apply one event idempotently. Returns True if it was newly applied,
    False if this event_id was already processed (redelivery)."""
    with conn.transaction():
        cur = conn.execute(
            """
            INSERT INTO processed_events
                (event_id, event_type, order_id, topic, partition, record_offset, payload)
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb)
            ON CONFLICT (event_id) DO NOTHING
            RETURNING event_id
            """,
            (event_id, event_type, order_id, topic, partition, offset,
             json.dumps(payload)),
        )
        if cur.fetchone() is None:
            return False  # already applied: exactly-once effect preserved

        if event_type == "order.created":
            p = OrderCreatedPayload.model_validate(payload)
            conn.execute(
                """
                INSERT INTO orders
                    (order_id, customer_id, total, currency, status, created_at)
                VALUES (%s, %s, %s, %s, 'CREATED', now())
                ON CONFLICT (order_id) DO NOTHING
                """,
                (p.order_id, p.customer_id, Decimal(p.total), p.currency),
            )
        elif event_type == "inventory.reserved":
            p = InventoryReservedPayload.model_validate(payload)
            conn.execute(
                """
                INSERT INTO inventory_reservations
                    (order_id, sku, qty, warehouse, reserved_at)
                VALUES (%s, %s, %s, %s, now())
                ON CONFLICT (order_id, sku) DO UPDATE
                    SET qty = EXCLUDED.qty,
                        warehouse = EXCLUDED.warehouse,
                        reserved_at = now()
                """,
                (p.order_id, p.sku, p.qty, p.warehouse),
            )
            conn.execute(
                "UPDATE orders SET status = 'RESERVED', updated_at = now() "
                "WHERE order_id = %s",
                (p.order_id,),
            )
        elif event_type == "shipment.updated":
            p = ShipmentUpdatedPayload.model_validate(payload)
            conn.execute(
                """
                INSERT INTO shipments
                    (shipment_id, order_id, status, carrier, tracking_no, updated_at)
                VALUES (%s, %s, %s, %s, %s, now())
                ON CONFLICT (shipment_id) DO UPDATE
                    SET status = EXCLUDED.status,
                        carrier = EXCLUDED.carrier,
                        tracking_no = EXCLUDED.tracking_no,
                        updated_at = now()
                """,
                (p.shipment_id, p.order_id, p.status, p.carrier, p.tracking_no),
            )
            conn.execute(
                "UPDATE orders SET status = %s, updated_at = now() "
                "WHERE order_id = %s",
                (f"SHIPPED_{p.status}", p.order_id),
            )
        else:
            raise ValueError(f"unknown event type: {event_type}")
    return True


def record_attempt(
    conn: psycopg.Connection, *, event_id: UUID, attempt_no: int, error: str | None
) -> None:
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO processing_attempts (event_id, attempt_no, error)
            VALUES (%s, %s, %s)
            ON CONFLICT (event_id, attempt_no) DO NOTHING
            """,
            (event_id, attempt_no, error),
        )


def record_dead_letter(
    conn: psycopg.Connection,
    *,
    event_id: UUID,
    event_type: str | None,
    order_id: str | None,
    topic: str,
    partition: int,
    offset: int,
    payload: dict | None,
    error: str,
    attempts: int,
) -> None:
    with conn.transaction():
        conn.execute(
            """
            INSERT INTO dead_letter_events
                (event_id, event_type, order_id, topic, partition, record_offset,
                 payload, error, attempts)
            VALUES (%s, %s, %s, %s, %s, %s, %s::jsonb, %s, %s)
            ON CONFLICT (event_id) DO NOTHING
            """,
            (event_id, event_type, order_id, topic, partition, offset,
             json.dumps(payload) if payload is not None else None, error, attempts),
        )


def get_event_status(conn: psycopg.Connection, event_id: UUID) -> dict | None:
    row = conn.execute(
        "SELECT event_id, event_type, order_id, topic, partition, record_offset, "
        "processed_at FROM processed_events WHERE event_id = %s",
        (event_id,),
    ).fetchone()
    if row is None:
        return None
    return {
        "event_id": str(row[0]), "event_type": row[1], "order_id": row[2],
        "topic": row[3], "partition": row[4], "offset": row[5],
        "processed_at": row[6].isoformat(), "status": "processed",
    }


def get_order(conn: psycopg.Connection, order_id: str) -> dict | None:
    row = conn.execute(
        "SELECT order_id, customer_id, total, currency, status, created_at, "
        "updated_at FROM orders WHERE order_id = %s",
        (order_id,),
    ).fetchone()
    if row is None:
        return None
    reservations = conn.execute(
        "SELECT sku, qty, warehouse FROM inventory_reservations "
        "WHERE order_id = %s ORDER BY sku",
        (order_id,),
    ).fetchall()
    shipments = conn.execute(
        "SELECT shipment_id, status, carrier, tracking_no FROM shipments "
        "WHERE order_id = %s ORDER BY updated_at",
        (order_id,),
    ).fetchall()
    return {
        "order_id": row[0], "customer_id": row[1], "total": str(row[2]),
        "currency": row[3], "status": row[4],
        "created_at": row[5].isoformat(), "updated_at": row[6].isoformat(),
        "reservations": [
            {"sku": r[0], "qty": r[1], "warehouse": r[2]} for r in reservations
        ],
        "shipments": [
            {"shipment_id": s[0], "status": s[1], "carrier": s[2],
             "tracking_no": s[3]} for s in shipments
        ],
    }


def list_dead_letters(conn: psycopg.Connection, limit: int = 50) -> list[dict]:
    rows = conn.execute(
        "SELECT event_id, event_type, order_id, topic, partition, record_offset, "
        "error, attempts, dead_at FROM dead_letter_events "
        "ORDER BY dead_at DESC LIMIT %s",
        (limit,),
    ).fetchall()
    return [
        {"event_id": str(r[0]), "event_type": r[1], "order_id": r[2],
         "topic": r[3], "partition": r[4], "offset": r[5], "error": r[6],
         "attempts": r[7], "dead_at": r[8].isoformat()}
        for r in rows
    ]


def table(name: str) -> sql.Identifier:
    return sql.Identifier(name)
