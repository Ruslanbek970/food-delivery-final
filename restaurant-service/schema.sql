CREATE TABLE IF NOT EXISTS dishes (
    name  TEXT PRIMARY KEY,
    stock INT  NOT NULL CHECK (stock >= 0)
);

INSERT INTO dishes (name, stock) VALUES
    ('burger',   500),
    ('pizza',    300),
    ('plov',     3),
    ('shawarma', 400),
    ('sushi',    0)
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS kitchen_tickets (
    order_id   BIGINT PRIMARY KEY,
    items      JSONB       NOT NULL,
    status     TEXT        NOT NULL CHECK (status IN ('ACCEPTED', 'REJECTED', 'RELEASED')),
    reason     TEXT,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS processed_events (
    event_id     TEXT PRIMARY KEY,
    processed_at TIMESTAMPTZ NOT NULL DEFAULT now()
);

CREATE TABLE IF NOT EXISTS outbox (
    id           BIGSERIAL PRIMARY KEY,
    event_id     TEXT UNIQUE NOT NULL,
    topic        TEXT        NOT NULL,
    event_key    TEXT        NOT NULL,
    event_type   TEXT        NOT NULL,
    payload      JSONB       NOT NULL,
    created_at   TIMESTAMPTZ NOT NULL DEFAULT now(),
    published_at TIMESTAMPTZ
);

CREATE INDEX IF NOT EXISTS outbox_unpublished_idx ON outbox (id) WHERE published_at IS NULL;
