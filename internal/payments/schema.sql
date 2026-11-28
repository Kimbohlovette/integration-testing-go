-- Every webhook event we accepted. Saving it is our queue: the handler
-- answers right away and the worker applies events later, oldest first.
-- The primary key makes a resent event (same id) a no-op.
CREATE TABLE IF NOT EXISTS webhook_events (
    seq          bigserial UNIQUE,
    id           text PRIMARY KEY,
    type         text NOT NULL,
    order_id     text NOT NULL,
    payload      text NOT NULL,
    received_at  timestamptz NOT NULL DEFAULT now(),
    processed_at timestamptz
);

-- The payment state of each order.
CREATE TABLE IF NOT EXISTS payments (
    order_id   text PRIMARY KEY,
    status     text NOT NULL CHECK (status IN ('paid', 'refunded')),
    updated_at timestamptz NOT NULL DEFAULT now()
);
