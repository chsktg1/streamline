"""Fixtures: a real PostgreSQL 16 test database and a real Kafka-API broker
(Redpanda) with per-run topics, so every test is an end-to-end integration
test. No mocks, no SQLite, no in-memory broker.

- The test database `streamline_test` is dropped and recreated for each
  pytest session; a second pytest run therefore starts from a clean state.
- Topics and the consumer group get a random suffix per session so reruns
  never read stale offsets or records.
"""

from __future__ import annotations

import threading
import time
import uuid

import psycopg
import pytest
from kafka.admin import KafkaAdminClient, NewTopic

from streamline import config, store
from streamline.consumer import Worker

RUN_ID = uuid.uuid4().hex[:8]
ADMIN_DSN = "host=/var/run/postgresql dbname=postgres user=root"
TEST_DSN = "host=/var/run/postgresql dbname=streamline_test user=root"
TEST_TOPIC = f"orders.events.test-{RUN_ID}"
TEST_DLQ_TOPIC = f"orders.events.dlq.test-{RUN_ID}"
TEST_GROUP = f"streamline-test-{RUN_ID}"


def _wait_for(fn, timeout: float = 30.0, interval: float = 0.2):
    deadline = time.time() + timeout
    last = None
    while time.time() < deadline:
        try:
            result = fn()
        except Exception as exc:  # noqa: BLE001 - keep polling through transients
            last = exc
            result = None
        if result:
            return result
        time.sleep(interval)
    raise AssertionError(f"condition not met within {timeout}s (last error: {last})")


@pytest.fixture(scope="session", autouse=True)
def test_database():
    admin = psycopg.connect(ADMIN_DSN, autocommit=True)
    admin.execute("DROP DATABASE IF EXISTS streamline_test")
    admin.execute("CREATE DATABASE streamline_test")
    admin.close()
    store.init_schema(TEST_DSN)
    config.DSN = TEST_DSN
    yield
    # Leave the database in place for post-run inspection; the next
    # session drops and recreates it, so reruns start clean.


@pytest.fixture(scope="session", autouse=True)
def broker_topics():
    admin = KafkaAdminClient(bootstrap_servers=config.BROKER)
    admin.create_topics([
        NewTopic(TEST_TOPIC, num_partitions=1, replication_factor=1),
        NewTopic(TEST_DLQ_TOPIC, num_partitions=1, replication_factor=1),
    ])
    config.MAIN_TOPIC = TEST_TOPIC
    config.DLQ_TOPIC = TEST_DLQ_TOPIC
    config.CONSUMER_GROUP = TEST_GROUP
    deadline = time.time() + 30
    while time.time() < deadline:
        topics = admin.list_topics()
        if TEST_TOPIC in topics and TEST_DLQ_TOPIC in topics:
            break
        time.sleep(0.5)
    admin.close()
    yield


@pytest.fixture(scope="session", autouse=True)
def worker(test_database, broker_topics):
    w = Worker(dsn=TEST_DSN, topic=TEST_TOPIC, dlq_topic=TEST_DLQ_TOPIC,
               group_id=TEST_GROUP)
    thread = threading.Thread(target=w.run, daemon=True)
    thread.start()
    yield w
    w.stop()
    thread.join(timeout=10)


@pytest.fixture()
def producer():
    from streamline.producer import make_producer

    p = make_producer()
    yield p
    p.close()


@pytest.fixture()
def db():
    conn = psycopg.connect(TEST_DSN, autocommit=True)
    yield conn
    conn.close()


def wait_processed(conn, event_id, timeout: float = 30.0):
    return _wait_for(
        lambda: store.get_event_status(conn, event_id), timeout=timeout)


def wait_dead_lettered(conn, event_id, timeout: float = 30.0):
    def check():
        rows = store.list_dead_letters(conn, limit=100)
        return next((r for r in rows if r["event_id"] == str(event_id)), None)
    return _wait_for(check, timeout=timeout)


def count_processed(conn, event_id: str) -> int:
    row = conn.execute(
        "SELECT COUNT(*) FROM processed_events WHERE event_id = %s", (event_id,)
    ).fetchone()
    return row[0]


def unique_order(prefix: str) -> str:
    return f"{prefix}-{uuid.uuid4().hex[:8]}"
