CREATE TABLE IF NOT EXISTS couriers (
    id     SERIAL PRIMARY KEY,
    name   TEXT UNIQUE NOT NULL,
    status TEXT NOT NULL DEFAULT 'FREE' CHECK (status IN ('FREE', 'BUSY'))
);

INSERT INTO couriers (name) VALUES ('Arman'), ('Dana'), ('Timur'), ('Madi'), ('Zhanna')
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS deliveries (
    order_id     BIGINT PRIMARY KEY,
    courier_id   INT  NOT NULL REFERENCES couriers (id),
    address      TEXT NOT NULL,
    status       TEXT NOT NULL CHECK (status IN ('ASSIGNED', 'DELIVERED')),
    assigned_at  TIMESTAMPTZ NOT NULL DEFAULT now(),
    delivered_at TIMESTAMPTZ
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
