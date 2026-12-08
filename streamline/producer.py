"""Kafka producer: validated, idempotent, keyed by order_id.

- ``enable_idempotence=True`` + ``acks=all`` so the broker deduplicates
  producer retries and no acknowledged write is lost to a leader failure.
- The record key is the ``order_id``: all events for one order land on the
  same partition, so per-order ordering is preserved.
- The event_id travels in a header as well as in the JSON body, so a
  consumer can identify a poison record even when the body is unparseable.
"""

from __future__ import annotations

import json
from uuid import UUID

from kafka import KafkaProducer

from . import config
from .events import DomainEvent


def make_producer(broker: str | None = None) -> KafkaProducer:
    return KafkaProducer(
        bootstrap_servers=(broker or config.BROKER).split(","),
        acks="all",
        enable_idempotence=True,
        retries=5,
        value_serializer=lambda v: json.dumps(v, default=str).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )


def publish(
    producer: KafkaProducer,
    event: DomainEvent,
    topic: str | None = None,
) -> dict:
    """Publish one validated event. Returns broker ack metadata."""
    future = producer.send(
        topic or config.MAIN_TOPIC,
        key=event.order_id or None,
        value=event.model_dump(mode="json"),
        headers=[("event_id", str(event.event_id).encode("utf-8"))],
    )
    meta = future.get(timeout=30)
    producer.flush()
    return {
        "event_id": str(event.event_id),
        "event_type": event.event_type.value,
        "topic": meta.topic,
        "partition": meta.partition,
        "offset": meta.offset,
    }


def publish_raw(
    producer: KafkaProducer,
    *,
    topic: str,
    key: str | None,
    value: bytes,
    headers: list[tuple[str, bytes]] | None = None,
) -> dict:
    """Publish unvalidated bytes. Used by tests to inject poison messages.

    Uses a separate serializer-free producer: the shared producer JSON-encodes
    values, which would mangle raw poison bytes.
    """
    raw = KafkaProducer(
        bootstrap_servers=producer.config["bootstrap_servers"],
        acks="all",
    )
    try:
        future = raw.send(topic, key=key.encode() if key else None,
                          value=value, headers=headers or [])
        meta = future.get(timeout=30)
        raw.flush()
    finally:
        raw.close()
    return {"topic": meta.topic, "partition": meta.partition, "offset": meta.offset}
