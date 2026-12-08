"""Kafka consumer worker: at-least-once delivery, exactly-once effects.

Loop per record:
1. Parse the JSON body and validate the payload against the event schema.
   A record that fails parsing/validation is a poison message: it is retried
   ``MAX_ATTEMPTS`` times with backoff (the attempt is recorded in Postgres
   so the retry history is inspectable), then published to the DLQ topic and
   recorded in ``dead_letter_events``.
2. Apply the event with :func:`streamline.store.apply_event` — one DB
   transaction that both records the event and applies its effect, keyed by
   ``event_id`` so a redelivery is a no-op.
3. Commit the Kafka offset only after the DB transaction commits. A crash
   before the commit replays the record, which the dedupe key absorbs.

The worker never stops on a bad record: poison messages go to the DLQ and
processing continues with the next offset.
"""

from __future__ import annotations

import json
import logging
import signal
import threading
import time
from uuid import UUID

from kafka import KafkaConsumer, KafkaProducer

from . import config, store
from .events import DomainEvent

log = logging.getLogger("streamline.consumer")


class Worker:
    def __init__(
        self,
        broker: str | None = None,
        dsn: str | None = None,
        topic: str | None = None,
        dlq_topic: str | None = None,
        group_id: str | None = None,
        max_attempts: int | None = None,
        backoff: float | None = None,
    ):
        self.broker = broker or config.BROKER
        self.dsn = dsn or config.DSN
        self.topic = topic or config.MAIN_TOPIC
        self.dlq_topic = dlq_topic or config.DLQ_TOPIC
        self.group_id = group_id or config.CONSUMER_GROUP
        self.max_attempts = max_attempts or config.MAX_ATTEMPTS
        self.backoff = backoff if backoff is not None else config.RETRY_BACKOFF_SECONDS
        self._stop = threading.Event()
        self.processed = 0
        self.dead_lettered = 0

    def stop(self) -> None:
        self._stop.set()

    def _headers(self, record) -> dict[str, str]:
        return {k: v.decode("utf-8", "replace") for k, v in (record.headers or [])}

    def _handle_record(self, record, conn, dlq_producer) -> None:
        headers = self._headers(record)
        raw_event_id = headers.get("event_id")
        event_id = None
        try:
            event_id = UUID(raw_event_id) if raw_event_id else None
        except ValueError:
            event_id = None
        payload: dict | None = None
        event_type: str | None = None
        order_id: str | None = None

        last_error: Exception | None = None
        for attempt in range(1, self.max_attempts + 1):
            try:
                body = json.loads(record.value.decode("utf-8"))
                event = DomainEvent.model_validate(body)
                event.validate_payload()
                event_type = event.event_type.value
                order_id = event.order_id
                payload = event.payload
                if event_id is None:
                    event_id = event.event_id
                applied = store.apply_event(
                    conn,
                    event_id=event.event_id,
                    event_type=event_type,
                    order_id=order_id,
                    topic=record.topic,
                    partition=record.partition,
                    offset=record.offset,
                    payload=payload,
                )
                self.processed += 1
                log.info("applied event %s (new=%s) offset=%d",
                         event.event_id, applied, record.offset)
                return
            except Exception as exc:  # noqa: BLE001 - poison handling is the point
                last_error = exc
                if event_id is not None:
                    store.record_attempt(conn, event_id=event_id,
                                         attempt_no=attempt, error=str(exc))
                log.warning("attempt %d/%d failed for offset %d: %s",
                            attempt, self.max_attempts, record.offset, exc)
                if attempt < self.max_attempts:
                    time.sleep(self.backoff * attempt)

        # Exhausted retries: dead-letter it and move on.
        if event_id is None:
            # No usable id at all (unparseable body, no header): mint one so
            # the DLQ row is still queryable; the raw bytes are preserved
            # in the DLQ topic itself.
            import uuid as _uuid
            event_id = _uuid.uuid4()
        store.record_dead_letter(
            conn, event_id=event_id, event_type=event_type, order_id=order_id,
            topic=record.topic, partition=record.partition, offset=record.offset,
            payload=payload, error=str(last_error), attempts=self.max_attempts,
        )
        dlq_producer.send(
            self.dlq_topic,
            key=record.key.encode("utf-8") if isinstance(record.key, str)
            else record.key,
            value=record.value,
            headers=[("event_id", str(event_id).encode()),
                     ("error", str(last_error).encode())],
        )
        dlq_producer.flush()
        self.dead_lettered += 1
        log.error("dead-lettered offset %d after %d attempts: %s",
                  record.offset, self.max_attempts, last_error)

    def run(self, max_records: int | None = None) -> None:
        """Consume until stopped (or until max_records, for tests/scripts)."""
        consumer = KafkaConsumer(
            self.topic,
            bootstrap_servers=self.broker.split(","),
            group_id=self.group_id,
            enable_auto_commit=False,
            auto_offset_reset="earliest",
            value_deserializer=lambda v: v,  # raw bytes; parsing is ours
            key_deserializer=lambda k: k.decode("utf-8") if k else None,
            consumer_timeout_ms=1000,
        )
        dlq_producer = KafkaProducer(
            bootstrap_servers=self.broker.split(","),
            acks="all", enable_idempotence=True,
        )
        conn = store.connect(self.dsn)
        seen = 0
        try:
            while not self._stop.is_set():
                records = consumer.poll(timeout_ms=1000, max_records=100)
                if not records:
                    if max_records is not None and seen >= max_records:
                        return
                    continue
                for _tp, batch in records.items():
                    for record in batch:
                        self._handle_record(record, conn, dlq_producer)
                        seen += 1
                        # Offset commit only after the DB write committed.
                        consumer.commit()
                        if max_records is not None and seen >= max_records:
                            return
        finally:
            consumer.close()
            dlq_producer.close()
            conn.close()


def main() -> None:
    logging.basicConfig(level=logging.INFO,
                        format="%(asctime)s %(levelname)s %(name)s %(message)s")
    store.init_schema()
    worker = Worker()
    signal.signal(signal.SIGINT, lambda *_: worker.stop())
    signal.signal(signal.SIGTERM, lambda *_: worker.stop())
    log.info("streamline worker started: topic=%s group=%s broker=%s",
             worker.topic, worker.group_id, worker.broker)
    worker.run()


if __name__ == "__main__":
    main()
