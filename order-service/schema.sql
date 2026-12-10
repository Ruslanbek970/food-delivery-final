CREATE TABLE IF NOT EXISTS menu (
    dish  TEXT PRIMARY KEY,
    title TEXT NOT NULL,
    price INT  NOT NULL CHECK (price > 0)
);

INSERT INTO menu (dish, title, price) VALUES
    ('burger',   'Бургер',   2500),
    ('pizza',    'Пицца',    3500),
    ('plov',     'Плов',     2200),
    ('shawarma', 'Шаурма',   1800),
    ('sushi',    'Суши сет', 4200)
ON CONFLICT DO NOTHING;

CREATE TABLE IF NOT EXISTS orders (
    id         BIGSERIAL,
    created_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    customer   TEXT        NOT NULL,
    items      JSONB       NOT NULL,
    total      INT         NOT NULL CHECK (total > 0),
    address    TEXT        NOT NULL,
    comment    TEXT,
    status     TEXT        NOT NULL,
    courier    TEXT,
    note       TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT now(),
    PRIMARY KEY (id, created_at)
) PARTITION BY RANGE (created_at);

DO $$
DECLARE
    month_start DATE;
BEGIN
    FOR month_start IN
        SELECT generate_series(date_trunc('month', now()) - interval '12 months',
                               date_trunc('month', now()) + interval '3 months',
                               interval '1 month')::date
    LOOP
        BEGIN
            EXECUTE format('CREATE TABLE IF NOT EXISTS %I PARTITION OF orders FOR VALUES FROM (%L) TO (%L)',
                           'orders_' || to_char(month_start, 'YYYY_MM'), month_start, month_start + interval '1 month');
        EXCEPTION WHEN others THEN
            RAISE NOTICE 'partition for % skipped: %', month_start, SQLERRM;
        END;
    END LOOP;
END $$;

CREATE TABLE IF NOT EXISTS orders_default PARTITION OF orders DEFAULT;

CREATE INDEX IF NOT EXISTS orders_customer_created_idx ON orders (customer, created_at DESC);

CREATE TABLE IF NOT EXISTS idempotency_keys (
    key        TEXT PRIMARY KEY,
    order_id   BIGINT,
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
