-- Streamline schema: idempotent event store + order/supply-chain projections.
-- Every write is keyed by the event's own id so reprocessing the same event
-- can never double-apply its effect.

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     UUID PRIMARY KEY,
    event_type   TEXT NOT NULL,
    order_id     TEXT NOT NULL,
    topic        TEXT NOT NULL,
    partition    INT NOT NULL,
    record_offset BIGINT NOT NULL,
    payload      JSONB NOT NULL,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);
CREATE INDEX IF NOT EXISTS idx_processed_events_order
    ON processed_events (order_id, processed_at);

CREATE TABLE IF NOT EXISTS orders (
    order_id    TEXT PRIMARY KEY,
    customer_id TEXT NOT NULL,
    total       NUMERIC(12, 2) NOT NULL,
    currency    TEXT NOT NULL DEFAULT 'USD',
    status      TEXT NOT NULL DEFAULT 'CREATED',
    created_at  TIMESTAMPTZ NOT NULL,
    updated_at  TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS inventory_reservations (
    order_id   TEXT NOT NULL,
    sku        TEXT NOT NULL,
    qty        INT NOT NULL CHECK (qty > 0),
    warehouse  TEXT NOT NULL,
    reserved_at TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (order_id, sku)
);

CREATE TABLE IF NOT EXISTS shipments (
    shipment_id TEXT PRIMARY KEY,
    order_id    TEXT NOT NULL REFERENCES orders (order_id),
    status      TEXT NOT NULL,
    carrier     TEXT,
    tracking_no TEXT,
    updated_at  TIMESTAMPTZ NOT NULL
);
CREATE INDEX IF NOT EXISTS idx_shipments_order ON shipments (order_id);

-- Attempts are recorded so a poison message's retry history is inspectable.
CREATE TABLE IF NOT EXISTS processing_attempts (
    event_id   UUID NOT NULL,
    attempt_no INT NOT NULL,
    error      TEXT,
    attempted_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (event_id, attempt_no)
);

CREATE TABLE IF NOT EXISTS dead_letter_events (
    event_id     UUID PRIMARY KEY,
    event_type   TEXT,
    order_id     TEXT,
    topic        TEXT NOT NULL,
    partition    INT NOT NULL,
    record_offset BIGINT NOT NULL,
    payload      JSONB,
    error        TEXT NOT NULL,
    attempts     INT NOT NULL,
    dead_at      TIMESTAMPTZ NOT NULL DEFAULT now()
);
