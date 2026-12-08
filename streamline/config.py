"""Configuration from environment, with local-dev defaults."""

from __future__ import annotations

import os

BROKER = os.environ.get("STREAMLINE_BROKER", "localhost:9092")
# psycopg DSN; default matches a local PostgreSQL 16 over a Unix socket,
# the same setup the earlier builds used. Override with STREAMLINE_DSN.
DSN = os.environ.get(
    "STREAMLINE_DSN",
    "host=/var/run/postgresql dbname=streamline user=root",
)
MAIN_TOPIC = os.environ.get("STREAMLINE_TOPIC", "orders.events")
DLQ_TOPIC = os.environ.get("STREAMLINE_DLQ_TOPIC", "orders.events.dlq")
CONSUMER_GROUP = os.environ.get("STREAMLINE_GROUP", "streamline-workers")
# Retry policy for a single record before it is dead-lettered.
MAX_ATTEMPTS = int(os.environ.get("STREAMLINE_MAX_ATTEMPTS", "3"))
RETRY_BACKOFF_SECONDS = float(os.environ.get("STREAMLINE_RETRY_BACKOFF", "0.5"))
